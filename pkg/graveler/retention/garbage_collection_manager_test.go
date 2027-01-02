package retention_test

import (
	"bufio"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/treeverse/lakefs/pkg/block"
	"github.com/treeverse/lakefs/pkg/block/mem"
	"github.com/treeverse/lakefs/pkg/config"
	"github.com/treeverse/lakefs/pkg/graveler"
	"github.com/treeverse/lakefs/pkg/graveler/retention"
	"github.com/treeverse/lakefs/pkg/graveler/testutil"
)

var cases = []struct {
	Name      string
	StorageID graveler.StorageID
}{
	{
		Name:      "Default StorageID",
		StorageID: config.SingleBlockstoreID,
	},
	{
		Name:      "Another StorageID",
		StorageID: "something-else",
	},
}

func TestGarbageCollectionManager_GetUncommittedLocation(t *testing.T) {
	t.Parallel()
	blockAdapter := mem.New(t.Context())
	refMgr := &testutil.RefsFake{}
	const prefix = "test_prefix"
	const runID = "my_test_runID"
	ns := graveler.StorageNamespace("mem://test-namespace/my-repo")
	path := fmt.Sprintf("%s/%s/retention/gc/uncommitted/%s/uncommitted/", ns, prefix, runID)

	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			gc := retention.NewGarbageCollectionManager(blockAdapter, refMgr, prefix)
			location, err := gc.GetUncommittedLocation(runID, tc.StorageID, ns)
			require.NoError(t, err)
			require.Equal(t, path, location)
		})
	}
}

func createTestFile(t *testing.T, filename, testLine string, count int) {
	t.Helper()
	fd, err := os.Create(filename)
	require.NoError(t, err)
	defer func() { _ = fd.Close() }()
	for i := range count {
		_, err := fmt.Fprintf(fd, "%s_%d\n", testLine, i)
		require.NoError(t, err)
	}
}

func TestGarbageCollectionManager_SaveGarbageCollectionUncommitted(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	blockAdapter := mem.New(t.Context())
	refMgr := &testutil.RefsFake{}
	const prefix = "test_prefix"
	const runID = "my_test_runID"
	const repoID = "my-repo"
	ns := graveler.StorageNamespace("mem://test-namespace/" + repoID)

	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			repositoryRec := graveler.RepositoryRecord{
				RepositoryID: repoID,
				Repository: &graveler.Repository{
					StorageID:        tc.StorageID,
					StorageNamespace: ns,
					CreationDate:     time.Now(),
					DefaultBranchID:  "",
					State:            graveler.RepositoryState_ACTIVE,
					InstanceUID:      uuid.New().String(),
				},
			}
			gc := retention.NewGarbageCollectionManager(blockAdapter, refMgr, prefix)
			location, err := gc.GetUncommittedLocation(runID, tc.StorageID, ns)
			require.NoError(t, err)
			filename := "uncommitted_test_file"
			testLine := "TestLine"
			lineCount := 5
			createTestFile(t, filename, testLine, lineCount)
			defer os.Remove(filename)
			err = gc.SaveGarbageCollectionUncommitted(ctx, &repositoryRec, filename, runID)
			require.NoError(t, err)
			reader, err := blockAdapter.Get(ctx, block.ObjectPointer{
				StorageID:        "",
				StorageNamespace: "",
				Identifier:       fmt.Sprintf("%s%s", location, filename),
				IdentifierType:   block.IdentifierTypeFull,
			})
			require.NoError(t, err)
			fileScanner := bufio.NewScanner(reader)
			line := 0
			for fileScanner.Scan() {
				require.Equal(t, fmt.Sprintf("%s_%d", testLine, line), fileScanner.Text())
				line += 1
			}
			require.Equal(t, lineCount, line)
		})
	}
}

func TestGarbageCollectionManager_SaveAndGetRules(t *testing.T) {
	t.Parallel()
	ns := graveler.StorageNamespace("mem://test-namespace/my-repo")
	previousRules := &graveler.GarbageCollectionRules{DefaultRetentionDays: 7}

	tests := []struct {
		name  string
		rules *graveler.GarbageCollectionRules
	}{
		{
			name:  "zero default without branches",
			rules: &graveler.GarbageCollectionRules{BranchRetentionDays: map[string]int32{}},
		},
		{
			name:  "zero default with branch",
			rules: &graveler.GarbageCollectionRules{BranchRetentionDays: map[string]int32{"main": 3}},
		},
		{
			name:  "non-zero default without branches",
			rules: &graveler.GarbageCollectionRules{DefaultRetentionDays: 5},
		},
		{
			name:  "nil deletes rules",
			rules: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			gc := retention.NewGarbageCollectionManager(mem.New(ctx), &testutil.RefsFake{}, "test_prefix")
			require.NoError(t, gc.SaveRules(ctx, config.SingleBlockstoreID, ns, previousRules))
			require.NoError(t, gc.SaveRules(ctx, config.SingleBlockstoreID, ns, tt.rules))

			got, err := gc.GetRules(ctx, config.SingleBlockstoreID, ns)
			if tt.rules == nil {
				require.ErrorIs(t, err, graveler.ErrNotFound)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.rules.GetDefaultRetentionDays(), got.GetDefaultRetentionDays())
			require.Len(t, got.GetBranchRetentionDays(), len(tt.rules.GetBranchRetentionDays()))
			for branch, days := range tt.rules.GetBranchRetentionDays() {
				require.Equal(t, days, got.GetBranchRetentionDays()[branch])
			}
		})
	}
}
