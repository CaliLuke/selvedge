package replay

import (
	"context"
	"fmt"
	"runtime"
	"testing"
	"weak"

	"github.com/stretchr/testify/require"

	"github.com/CaliLuke/selvedge/backend"
)

// Synthetic headers are allocated only on demand. Weak references let the
// test check retention during replay, independently of heap and GC tuning.
type generatedHistory struct {
	backend.Store
	count int64
	calls int
	first weak.Pointer[backend.HistoryEntry]
}

func (g *generatedHistory) OpenReplay(_ context.Context, id string) (*backend.ReplayHead, error) {
	return &backend.ReplayHead{Instance: &backend.WorkflowInstance{InstanceID: id}, Commands: g.count, Events: g.count}, nil
}
func (g *generatedHistory) ReplayPage(_ context.Context, _ backend.ReplayPoint, c backend.HistoryCursor) ([]backend.HistoryEntry, error) {
	g.calls++
	page := make([]backend.HistoryEntry, min(backend.ReplayPageSize, g.count-c.After))
	for i := range page {
		seq := c.After + int64(i) + 1
		page[i] = backend.HistoryEntry{ID: seq, Seq: seq, ActivityID: fmt.Sprintf("explicit-%d", seq), Command: "receive_async:x", EventType: backend.HistorySignalNone}
	}
	if c.After == 0 {
		g.first = weak.Make(&page[0])
	}
	return page, nil
}
func TestStreamReleasesEarlierPages(t *testing.T) {
	const count = 32769
	for _, purpose := range []ReplayPurpose{QueryPurpose, VerifyPurpose} {
		src := &generatedHistory{count: count}
		snap, err := OpenSnapshot(t.Context(), src, "long")
		require.NoError(t, err)
		require.Zero(t, src.calls)
		runner := func(ec *ExecutionContext) (any, error) {
			for i := 1; i <= count; i++ {
				cmd, err := ec.Issue("receive_async:x", fmt.Sprintf("explicit-%d", i))
				if err != nil {
					return nil, err
				}
				cmd.End()
				if i == 1 && src.calls != 1 {
					ec.Fail(fmt.Errorf("eagerly fetched %d pages", src.calls))
				}
			}
			return nil, nil
		}
		execution, err := new(Engine).Replay(t.Context(), "long", runner, snap, purpose)
		require.NoError(t, err)
		require.Equal(t, int64(count), execution.Position)
		require.Equal(t, 1025, src.calls)
		runtime.GC()
		require.Nil(t, src.first.Value(), "first header page still pinned by active execution")
		execution.Close()
	}
}

func TestTruncatedHistoryPageFails(t *testing.T) {
	src := &generatedHistory{count: 35}
	snap, err := OpenSnapshot(t.Context(), src, "truncated")
	require.NoError(t, err)
	src.count--
	require.ErrorContains(t, snap.Walk(t.Context(), func(*backend.HistoryEvent) error { return nil }), "incomplete history index")
}
