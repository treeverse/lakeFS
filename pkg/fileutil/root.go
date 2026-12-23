package fileutil

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// ErrSymlinkInPath is returned when a directory leading to a path is a symlink.
var ErrSymlinkInPath = errors.New("directory in path is a symlink")

// VerifyNoSymlinkDirs reports ErrSymlinkInPath when dirPath, or any directory above it up to
// root, is a symlink.  Directories that do not exist are accepted.  root refuses to follow a
// symlink out of its tree; this also refuses one that stays inside it.
func VerifyNoSymlinkDirs(root *os.Root, dirPath string) error {
	for dir := filepath.Clean(dirPath); dir != "."; dir = filepath.Dir(dir) {
		info, err := root.Lstat(dir)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			continue
		case err != nil:
			return err
		case info.Mode()&os.ModeSymlink != 0:
			return fmt.Errorf("%w: %s", ErrSymlinkInPath, filepath.Join(root.Name(), dir))
		}
	}
	return nil
}
