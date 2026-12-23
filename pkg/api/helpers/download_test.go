package helpers

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/treeverse/lakefs/pkg/uri"
)

func TestDownloadRejectsDestinationOutsideTargetRoot(t *testing.T) {
	parent := t.TempDir()
	targetRootDir := filepath.Join(parent, "root")
	require.NoError(t, os.Mkdir(targetRootDir, 0o755))
	targetRoot, err := os.OpenRoot(targetRootDir)
	require.NoError(t, err)
	defer func() { _ = targetRoot.Close() }()

	d := &Downloader{TargetRoot: targetRoot}
	u, err := uri.Parse("lakefs://repo/ref/path")
	require.NoError(t, err)

	for _, dst := range []string{filepath.Join("..", "outside.txt"), filepath.Join(parent, "outside.txt")} {
		err = d.downloadObjectCore(context.Background(), *u, dst, nil, nil)
		require.Error(t, err)
	}
	require.NoFileExists(t, filepath.Join(parent, "outside.txt"))
}
