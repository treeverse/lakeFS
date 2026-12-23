package local

import (
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"

	"github.com/treeverse/lakefs/pkg/api/apigen"
	"github.com/treeverse/lakefs/pkg/api/apiutil"
	"github.com/treeverse/lakefs/pkg/uri"
)

const (
	// DefaultFilePermissions Octal representation of default file permissions
	DefaultFilePermissions = 0o100666
)

// POSIX special mode bits, spelled out rather than taken from syscall so that this file builds
// on every platform.
const (
	posixSetuid = 0o4000
	posixSetgid = 0o2000
	posixSticky = 0o1000
)

// posixFileMode converts a raw POSIX st_mode, which is what POSIXPermissions.Mode carries, into
// the os.FileMode form os.Chmod and friends expect.  The file type bits are dropped and the
// special bits are moved to their os.FileMode positions.
func posixFileMode(mode os.FileMode) os.FileMode {
	fileMode := mode.Perm()
	if mode&posixSetuid != 0 {
		fileMode |= os.ModeSetuid
	}
	if mode&posixSetgid != 0 {
		fileMode |= os.ModeSetgid
	}
	if mode&posixSticky != 0 {
		fileMode |= os.ModeSticky
	}
	return fileMode
}

var (
	// umask - internal, init only once. Use only via GetDefaultPermissions call
	umask = -1
	// defaultOwnership - internal, init only once. Use only via GetDefaultPermissions call
	defaultOwnership  *POSIXOwnership
	getOwnershipMutex sync.Mutex

	ErrUnsupportedFS = errors.New("unsupported filesystem")
)

type POSIXOwnership struct {
	UID int
	GID int
}

type POSIXPermissions struct {
	POSIXOwnership
	Mode os.FileMode
}

// GetDefaultPermissions - returns default permissions as defined by file system. Public for testing purposes
func GetDefaultPermissions(isDir bool) POSIXPermissions {
	getOwnershipMutex.Lock()
	defer getOwnershipMutex.Unlock()
	mode := DefaultFilePermissions - getUmask()
	if isDir {
		mode = DefaultDirectoryPermissions - getUmask()
	}
	if defaultOwnership == nil {
		defaultOwnership = &POSIXOwnership{
			UID: os.Getuid(),
			GID: os.Getgid(),
		}
	}
	return POSIXPermissions{
		POSIXOwnership: *defaultOwnership,
		Mode:           os.FileMode(mode), //nolint:gosec
	}
}

// chmodBestEffort applies mode, giving up the setgid bit and then any other special bit if the
// platform refuses them.  Failing instead would not preserve those bits: chmod drops what the
// caller may not set and reports success, so no platform ever wrote setgid for a file whose group
// the caller is outside.  Refusing would only turn a checkout that used to complete into one that
// aborts partway.  Setgid goes first because it alone carries that group restriction, which keeps
// any setuid or sticky bit the platform does allow.  The retries key off the refusal rather than
// off an OS, so they cover the BSDs too and never run where the first call already succeeds, as on
// Linux.
func chmodBestEffort(mode os.FileMode, chmod func(os.FileMode) error) error {
	err := chmod(mode)
	if err == nil {
		return err
	}
	for _, fallback := range []os.FileMode{mode &^ os.ModeSetgid, mode.Perm()} {
		if fallback == mode {
			continue
		}
		if chmod(fallback) == nil {
			return nil
		}
	}
	return err
}

// getPermissionFromStats - Get POSIX mode and ownership from object metadata, fallback to default permissions in case metadata doesn't exist
// and withDefault is true
func getPermissionFromStats(stats apigen.ObjectStats, withDefault bool) (*POSIXPermissions, error) {
	permissions := POSIXPermissions{}
	if withDefault {
		permissions = GetDefaultPermissions(strings.HasSuffix(stats.Path, uri.PathSeparator))
	}

	if stats.Metadata != nil {
		posixPermissions, ok := stats.Metadata.Get(apiutil.POSIXPermissionsMetadataKey)
		if ok {
			// Unmarshal struct
			if err := json.Unmarshal([]byte(posixPermissions), &permissions); err != nil {
				return nil, err
			}
		}
	}

	return &permissions, nil
}

func getPermissionFromFileInfo(info os.FileInfo) (*POSIXPermissions, error) {
	return permissionsFromFileInfo(info)
}

func isPermissionsChanged(localFileInfo os.FileInfo, remoteFileStats apigen.ObjectStats, cfg Config) bool {
	if !cfg.IncludePerm {
		return false
	}
	local, err := getPermissionFromFileInfo(localFileInfo)
	if err != nil {
		return true
	}

	remote, err := getPermissionFromStats(remoteFileStats, false)
	if err != nil {
		return true
	}

	if cfg.IncludeUID && local.UID != remote.UID {
		return true
	}
	if cfg.IncludeGID && local.GID != remote.GID {
		return true
	}

	return local.Mode != remote.Mode
}
