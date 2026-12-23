package local

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/go-openapi/swag"
	"github.com/jedib0t/go-pretty/v6/progress"
	"github.com/treeverse/lakefs/pkg/api/apigen"
	"github.com/treeverse/lakefs/pkg/api/apiutil"
	"github.com/treeverse/lakefs/pkg/api/helpers"
	"github.com/treeverse/lakefs/pkg/fileutil"
	"github.com/treeverse/lakefs/pkg/uri"
	"golang.org/x/sync/errgroup"
)

func getMtimeFromStats(stats apigen.ObjectStats) (int64, error) {
	if stats.Metadata == nil {
		return stats.Mtime, nil
	}
	clientMtime, hasClientMtime := stats.Metadata.Get(apiutil.ClientMtimeMetadataKey)
	if hasClientMtime {
		// parse
		return strconv.ParseInt(clientMtime, 10, 64)
	}
	return stats.Mtime, nil
}

type Tasks struct {
	Downloaded uint64
	Uploaded   uint64
	Removed    uint64
}

type SyncManager struct {
	ctx         context.Context
	client      *apigen.ClientWithResponses
	httpClient  *http.Client
	progressBar *ProgressPool
	tasks       Tasks
	cfg         Config
}

func NewSyncManager(ctx context.Context, client *apigen.ClientWithResponses, httpClient *http.Client, cfg Config) *SyncManager {
	sm := &SyncManager{
		ctx:         ctx,
		client:      client,
		httpClient:  httpClient,
		progressBar: NewProgressPool(),
		cfg:         cfg,
	}
	if cfg.NoProgress {
		sm.progressBar.pw.Style().Visibility = progress.StyleVisibility{}
	}
	return sm
}

// Sync - sync changes between remote and local directory given the Changes channel.
// For each change, will apply download, upload or delete according to the change type and change source
func (s *SyncManager) Sync(rootPath string, remote *uri.URI, changeSet <-chan *Change) error {
	// Every filesystem operation below goes through root, confining reads and writes to rootPath
	// even when a key or an existing symlink points elsewhere.
	root, err := os.OpenRoot(rootPath)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()

	s.progressBar.Start()
	defer s.progressBar.Stop()

	wg, ctx := errgroup.WithContext(s.ctx)
	for i := 0; i < s.cfg.Parallelism; i++ {
		wg.Go(func() error {
			for change := range changeSet {
				if err := s.apply(ctx, root, remote, change); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if err := wg.Wait(); err != nil {
		return err
	}
	if s.cfg.IncludePerm {
		return nil // Do not prune directories in this case to preserve directories and permissions
	}
	_, err = fileutil.PruneEmptyDirectories(rootPath)
	return err
}

// localRelPath converts a lakeFS key to a path relative to the sync root.  It is not validated
// here: the root rejects anything escaping the root when the path is used.
func localRelPath(p string) string {
	return filepath.FromSlash(strings.TrimPrefix(p, uri.PathSeparator))
}

func (s *SyncManager) apply(ctx context.Context, root *os.Root, remote *uri.URI, change *Change) error {
	switch change.Type {
	case ChangeTypeAdded, ChangeTypeModified:
		switch change.Source {
		case ChangeSourceRemote:
			// remotely changed something, download it!
			if err := s.download(ctx, root, remote, change.Path); err != nil {
				return fmt.Errorf("download %s failed: %w", change.Path, err)
			}
		case ChangeSourceLocal:
			// we wrote something, upload it!
			if err := s.upload(ctx, root, remote, change.Path); err != nil {
				return fmt.Errorf("upload %s failed: %w", change.Path, err)
			}
		default:
			panic("invalid change source")
		}
	case ChangeTypeRemoved:
		if change.Source == ChangeSourceRemote {
			// remote deleted something, delete it locally!
			if err := s.deleteLocal(root, change); err != nil {
				return fmt.Errorf("delete local %s failed: %w", change.Path, err)
			}
		} else {
			// we deleted something, delete it on remote!
			if err := s.deleteRemote(ctx, remote, change); err != nil {
				return fmt.Errorf("delete remote %s failed: %w", change.Path, err)
			}
		}
	case ChangeTypeConflict:
		return ErrConflict
	default:
		panic("invalid change type")
	}
	return nil
}

func (s *SyncManager) downloadFile(ctx context.Context, root *os.Root, remote *uri.URI, path, relPath string, objStat apigen.ObjectStats) (err error) {
	sizeBytes := swag.Int64Value(objStat.SizeBytes)
	f, err := root.Create(relPath)
	if err != nil {
		// Sometimes we get a file that is actually a directory marker (Spark loves writing those).
		// If we already have the directory, we can skip it.
		if errors.Is(err, syscall.EISDIR) && sizeBytes == 0 {
			return nil // no further action required!
		}
		return fmt.Errorf("could not create file '%s': %w", filepath.Join(root.Name(), relPath), err)
	}
	defer func() {
		// Close flushes, so its failure means the file on disk is short of what was downloaded.
		err = errors.Join(err, f.Close())
	}()

	if sizeBytes == 0 { // if size is empty just create file
		spinner := s.progressBar.AddSpinner("download " + path)
		atomic.AddUint64(&s.tasks.Downloaded, 1)
		defer spinner.Done()
		return nil
	}

	bo := backoff.WithMaxRetries(backoff.NewExponentialBackOff(), s.cfg.MaxDownloadRetries)
	isRetry := false
	return backoff.Retry(func() error {
		var body io.Reader
		if s.cfg.Presign {
			resp, err := s.httpClient.Get(objStat.PhysicalAddress)
			if err != nil {
				return err
			}
			defer func() {
				_ = resp.Body.Close()
			}()
			if resp.StatusCode != http.StatusOK {
				return fmt.Errorf("%s (pre-signed GET: HTTP %d): %w", path, resp.StatusCode, ErrDownloadingFile)
			}
			body = resp.Body
		} else {
			resp, err := s.client.GetObject(ctx, remote.Repository, remote.Ref, &apigen.GetObjectParams{
				Path: filepath.ToSlash(filepath.Join(remote.GetPath(), path)),
			})
			if err != nil {
				return err
			}
			defer func() {
				_ = resp.Body.Close()
			}()
			if resp.StatusCode != http.StatusOK {
				return fmt.Errorf("%s (GetObject: HTTP %d): %w", path, resp.StatusCode, ErrDownloadingFile)
			}
			body = resp.Body
		}

		if isRetry {
			// If we are retrying, we need to reset the file pointer to the beginning
			if _, err := f.Seek(0, io.SeekStart); err != nil {
				return fmt.Errorf("could not seek to start of file '%s': %w", filepath.Join(root.Name(), relPath), err)
			}
		}
		isRetry = true

		b := s.progressBar.AddReader(fmt.Sprintf("download %s", path), sizeBytes)
		defer func() {
			if err != nil {
				b.Error()
			} else {
				atomic.AddUint64(&s.tasks.Downloaded, 1)
				b.Done()
			}
		}()

		barReader := b.Reader(body)
		_, err = io.Copy(f, barReader)
		if err != nil {
			return fmt.Errorf("could not write file '%s': %w", filepath.Join(root.Name(), relPath), err)
		}
		return nil
	}, bo)
}

func (s *SyncManager) download(ctx context.Context, root *os.Root, remote *uri.URI, p string) error {
	relPath := localRelPath(p)
	remotePath := filepath.ToSlash(p)
	if remote.GetPath() != "" {
		remotePath = fmt.Sprintf("%s%s%s", path.Clean(remote.GetPath()), uri.PathSeparator, remotePath)
	}

	// A key ending in a separator is a directory marker, so the marker itself is the directory to
	// create rather than its parent.
	isDir := strings.HasSuffix(p, uri.PathSeparator)
	dirToCreate := filepath.Dir(relPath)
	if isDir {
		dirToCreate = relPath
	}

	// Ensure no symlinks exist in the path from destination to root
	if err := fileutil.VerifyNoSymlinkDirs(root, dirToCreate); err != nil {
		return fmt.Errorf("%w: %w", ErrDownloadingFile, err)
	}

	// This is where we create directories (i.e. for directory markers in lakeFS) Permissions are modified later in code as needed
	if dirToCreate != "." {
		if err := root.MkdirAll(dirToCreate, posixFileMode(DefaultDirectoryPermissions)); err != nil {
			return err
		}
	}

	statResp, err := s.client.StatObjectWithResponse(ctx, remote.Repository, remote.Ref, &apigen.StatObjectParams{
		Path:         remotePath,
		Presign:      swag.Bool(s.cfg.Presign),
		UserMetadata: swag.Bool(true),
	})
	if err != nil {
		return err
	}
	if statResp.StatusCode() != http.StatusOK {
		httpErr := apigen.Error{Message: "no content"}
		_ = json.Unmarshal(statResp.Body, &httpErr)
		return fmt.Errorf("(stat: HTTP %d, message: %s): %w", statResp.StatusCode(), httpErr.Message, ErrDownloadingFile)
	}
	objStat := *statResp.JSON200
	// get mtime
	mtimeSecs, err := getMtimeFromStats(objStat)
	if err != nil {
		return err
	}
	lastModified := time.Unix(mtimeSecs, 0)

	var perm *POSIXPermissions
	if s.cfg.IncludePerm { // Optimization - fail on to get permissions from metadata before having to download the entire file
		if perm, err = getPermissionFromStats(objStat, true); err != nil {
			return err
		}
	} else if isDir {
		// Directory marker - skip
		return nil
	}

	if !isDir {
		// To avoid content truncation and/or writing through symlinks, we need to ensure the file does not exist before downloading
		if err := root.Remove(relPath); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("could not remove existing file '%s': %w", filepath.Join(root.Name(), relPath), err)
		}

		// Symlink handling - handled outside 'downloadFile' to return in case of symlink support, without fallthrough
		// which update mtime and permissions.
		if s.cfg.SymlinkSupport {
			if symlinkTarget, ok := objStat.Metadata.Get(apiutil.SymlinkMetadataKey); ok {
				// If symlink support is enabled and metadata contains a symlink target, create the symlink
				defer s.progressBar.AddSpinner("download " + p).Done()
				atomic.AddUint64(&s.tasks.Downloaded, 1)
				return root.Symlink(symlinkTarget, relPath)
			}
		}
		if err = s.downloadFile(ctx, root, remote, p, relPath, objStat); err != nil {
			return err
		}
	}

	// If we set mtime to the server returned one
	err = root.Chtimes(relPath, time.Now(), lastModified) // Explicit to catch in deferred func
	if err != nil {
		return err
	}

	// change ownership and permissions
	if s.cfg.IncludePerm {
		uid := perm.UID
		gid := perm.GID
		if !s.cfg.IncludeUID {
			uid = -1
		}
		if !s.cfg.IncludeGID {
			gid = -1
		}
		if err = root.Chown(relPath, uid, gid); err != nil {
			return err
		}
		err = chmodBestEffort(posixFileMode(perm.Mode), func(mode os.FileMode) error {
			return root.Chmod(relPath, mode)
		})
	}
	return err
}

func (s *SyncManager) upload(ctx context.Context, root *os.Root, remote *uri.URI, path string) error {
	relPath := localRelPath(path)
	remotePath := strings.TrimRight(remote.GetPath(), uri.PathSeparator)
	dest := strings.TrimPrefix(filepath.ToSlash(fmt.Sprintf("%s%s%s", remotePath, uri.PathSeparator, path)), uri.PathSeparator)

	fileStat, err := root.Lstat(relPath)
	if err != nil {
		return err
	}

	var contentSize int64
	mtimeString := strconv.FormatInt(fileStat.ModTime().Unix(), 10)
	metadata := map[string]string{
		apiutil.ClientMtimeMetadataKey: mtimeString,
	}
	var readerWrapper fileWrapper
	handleSymlink := s.cfg.SymlinkSupport && fileStat.Mode()&os.ModeSymlink != 0
	if handleSymlink {
		// If symlink support is enabled, upload as symlink
		target, err := root.Readlink(relPath)
		if err != nil {
			return fmt.Errorf("failed to read symlink target: %w", err)
		}
		metadata[apiutil.SymlinkMetadataKey] = target
		contentSize = 0
		content := bytes.NewReader([]byte{})
		readerWrapper.file = content
		readerWrapper.reader = content
	} else {
		// Regular file
		f, err := root.Open(relPath)
		if err != nil {
			return err
		}
		defer func() { _ = f.Close() }()
		contentSize = fileStat.Size()
		readerWrapper.file = f
		readerWrapper.reader = f
	}

	b := s.progressBar.AddReader("upload "+path, contentSize)
	defer func() {
		if err != nil {
			b.Error()
		} else {
			atomic.AddUint64(&s.tasks.Uploaded, 1)
			b.Done()
		}
	}()
	// Wrap the reader inside the readerWrapper with the progress bar
	readerWrapper.reader = b.Reader(readerWrapper.reader)

	// Include permissions only for regular files or directories
	if s.cfg.IncludePerm && !handleSymlink {
		if strings.HasSuffix(path, uri.PathSeparator) { // Create a 0 byte reader for directories
			// Use empty bytes reader for read and seek dirs
			readerWrapper = fileWrapper{
				file:   bytes.NewReader([]byte{}),
				reader: bytes.NewReader([]byte{}),
			}
		}
		permissions, err := getPermissionFromFileInfo(fileStat)
		if err != nil {
			return err
		}
		data, err := json.Marshal(permissions)
		if err != nil {
			return err
		}
		metadata[apiutil.POSIXPermissionsMetadataKey] = string(data)
	}

	// Upload the file
	if s.cfg.Presign {
		_, err = helpers.ClientUploadPreSign(
			ctx, s.client, s.httpClient, remote.Repository, remote.Ref, dest, metadata, "", readerWrapper, s.cfg.PresignMultipart)
	} else {
		_, err = helpers.ClientUpload(
			ctx, s.client, remote.Repository, remote.Ref, dest, metadata, "", readerWrapper)
	}
	return err
}

func (s *SyncManager) deleteLocal(root *os.Root, change *Change) (err error) {
	b := s.progressBar.AddSpinner("delete local: " + change.Path)
	defer func() {
		defer func() {
			if err != nil {
				b.Error()
			} else {
				atomic.AddUint64(&s.tasks.Removed, 1)
				b.Done()
			}
		}()
	}()
	err = root.Remove(localRelPath(change.Path))
	return
}

func (s *SyncManager) deleteRemote(ctx context.Context, remote *uri.URI, change *Change) (err error) {
	b := s.progressBar.AddSpinner("delete remote path: " + change.Path)
	defer func() {
		if err != nil {
			b.Error()
		} else {
			atomic.AddUint64(&s.tasks.Removed, 1)
			b.Done()
		}
	}()
	dest := filepath.ToSlash(filepath.Join(remote.GetPath(), change.Path))
	if strings.HasSuffix(change.Path, uri.PathSeparator) { // handle directory marker
		dest += uri.PathSeparator
	}
	resp, err := s.client.DeleteObjectWithResponse(ctx, remote.Repository, remote.Ref, &apigen.DeleteObjectParams{
		Path: dest,
	})
	if err != nil {
		return
	}
	if resp.StatusCode() != http.StatusNoContent {
		return fmt.Errorf("could not delete object: HTTP %d: %w", resp.StatusCode(), helpers.ResponseAsError(resp))
	}
	return
}

func (s *SyncManager) Summary() Tasks {
	return s.tasks
}
