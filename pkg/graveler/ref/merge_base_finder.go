package ref

import (
	"container/heap"
	"context"

	"github.com/treeverse/lakefs/pkg/graveler"
)

type CommitGetter interface {
	GetCommit(ctx context.Context, repository *graveler.RepositoryRecord, commitID graveler.CommitID) (*graveler.Commit, error)
}

type reachedFlags uint8

const (
	fromLeft reachedFlags = 1 << iota
	fromRight
)

// FindMergeBase finds the best common ancestor according to the definition in the git-merge-base documentation: https://git-scm.com/docs/git-merge-base
// One common ancestor is better than another common ancestor if the latter is an ancestor of the former.
func FindMergeBase(ctx context.Context, getter CommitGetter, repository *graveler.RepositoryRecord, leftID, rightID graveler.CommitID) (*graveler.Commit, error) {
	var cr *graveler.CommitRecord
	queue := NewCommitsGenerationPriorityQueue()
	reached := make(map[graveler.CommitID]reachedFlags)
	reached[rightID] |= fromRight
	reached[leftID] |= fromLeft
	commit, err := getCommitAndEnqueue(ctx, getter, &queue, repository, leftID)
	if err != nil {
		return nil, err
	}
	if leftID == rightID {
		return commit, nil
	}

	_, err = getCommitAndEnqueue(ctx, getter, &queue, repository, rightID)
	if err != nil {
		return nil, err
	}
	for {
		if queue.Len() == 0 {
			return nil, nil
		}
		cr = heap.Pop(&queue).(*graveler.CommitRecord)
		commitFlags := reached[cr.CommitID]
		if commitFlags&fromLeft != 0 && commitFlags&fromRight != 0 {
			// commit was reached from both left and right nodes. Commits are popped by descending
			// generation, so all of its descendants were already handled and no other common
			// ancestor that descends from it remains in the queue.
			return cr.Commit, nil
		}
		for _, parent := range cr.Parents {
			if _, exist := reached[parent]; !exist {
				// parent commit is queued only if it was not handled before. Otherwise, it and
				// all its ancestors were already queued and so, will have entries in 'reached' map
				_, err := getCommitAndEnqueue(ctx, getter, &queue, repository, parent)
				if err != nil {
					return nil, err
				}
			}
			// mark the parent with the flag values from its descendents. This is done regardless
			// of whether this parent commit is being queued in the current iteration or not.
			// The parent is checked for being reached from both sides only when it is popped,
			// after all of its descendants were handled.
			reached[parent] |= commitFlags
		}
	}
}

func getCommitAndEnqueue(ctx context.Context, getter CommitGetter, queue *CommitsGenerationPriorityQueue, repository *graveler.RepositoryRecord, commitID graveler.CommitID) (*graveler.Commit, error) {
	commit, err := getter.GetCommit(ctx, repository, commitID)
	if err != nil {
		return nil, err
	}
	heap.Push(queue, &graveler.CommitRecord{CommitID: commitID, Commit: commit})
	return commit, nil
}
