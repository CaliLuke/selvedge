package backend

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

type pages struct{ HistoryManager }

func (pages) GetHistoryPaginated(ctx context.Context, _ string, after int64, limit int) ([]*HistoryEvent, bool, error) {
	if ctx.Err() != nil {
		return nil, false, ctx.Err()
	}
	if after >= 3 {
		return nil, false, nil
	}
	return []*HistoryEvent{{ID: after + 1}}, after < 2, nil
}
func TestHistoryIterator(t *testing.T) {
	it := NewHistoryIterator(t.Context(), pages{}, "id", &HistoryIteratorOptions{BatchSize: 1})
	rows, err := it.Collect()
	require.NoError(t, err)
	require.Len(t, rows, 3)
	require.Equal(t, int64(3), rows[2].ID)
	require.NoError(t, it.Close())
	_, ok := it.Next()
	require.False(t, ok)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	it = NewHistoryIterator(ctx, pages{}, "id", nil)
	_, err = it.Collect()
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, it.Err(), context.Canceled)
}
