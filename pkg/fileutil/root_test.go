package fileutil_test

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/treeverse/lakefs/pkg/fileutil"
)

func TestVerifyNoSymlinkDirs(t *testing.T) {
	tests := []struct {
		name    string
		dirPath string
		wantErr error
	}{
		{name: "root itself", dirPath: "."},
		{name: "plain directory", dirPath: "real"},
		{name: "nested plain directory", dirPath: "real/deeper"},
		{name: "directory that does not exist", dirPath: "real/missing/deeper"},
		{name: "symlinked directory inside root", dirPath: "inside", wantErr: fileutil.ErrSymlinkInPath},
		{name: "below symlinked directory inside root", dirPath: "inside/deeper", wantErr: fileutil.ErrSymlinkInPath},
		{name: "symlinked directory out of root", dirPath: "outside", wantErr: fileutil.ErrSymlinkInPath},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root, err := os.OpenRoot(t.TempDir())
			require.NoError(t, err)
			defer func() { _ = root.Close() }()

			require.NoError(t, root.MkdirAll("real/deeper", 0o755))
			// "inside" stays within the root, "outside" leaves it.
			require.NoError(t, root.Symlink("real", "inside"))
			require.NoError(t, root.Symlink(t.TempDir(), "outside"))

			err = fileutil.VerifyNoSymlinkDirs(root, tt.dirPath)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}

	t.Run("path leaving the root", func(t *testing.T) {
		root, err := os.OpenRoot(t.TempDir())
		require.NoError(t, err)
		defer func() { _ = root.Close() }()
		require.Error(t, fileutil.VerifyNoSymlinkDirs(root, "../elsewhere"))
	})
}
