package fileutil

import (
	"os"
)

// Dir resolves names for filesystem operations.  UnconfinedDir resolves them as ordinary paths,
// while an *os.Root resolves them inside one directory tree and refuses anything that would leave
// it.
type Dir interface {
	// Create creates or truncates the file at name.
	Create(name string) (*os.File, error)
	// Remove removes the file at name.
	Remove(name string) error
	// MkdirAll creates the directory name along with any necessary parents.
	MkdirAll(name string, perm os.FileMode) error
	// Symlink creates a symbolic link at name pointing to target.
	Symlink(target, name string) error
}

var _ Dir = (*os.Root)(nil)

// UnconfinedDir returns a Dir that resolves names against the ambient filesystem, applying no
// confinement at all.  It holds no state, so callers may take it as often as they like.
func UnconfinedDir() Dir { return osDir{} }

// osDir is the Dir that UnconfinedDir returns.
type osDir struct{}

func (osDir) Create(name string) (*os.File, error) { return os.Create(name) }

func (osDir) Remove(name string) error { return os.Remove(name) }

func (osDir) MkdirAll(name string, perm os.FileMode) error { return os.MkdirAll(name, perm) }

func (osDir) Symlink(target, name string) error { return os.Symlink(target, name) }
