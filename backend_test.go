package selvedge

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/CaliLuke/selvedge/backend"
	"github.com/CaliLuke/selvedge/backend/backendtest"
)

func runSQLContract(t *testing.T, url string) {
	backendtest.Run(t, sqlOpener(url))
}
func sqlOpener(url string) backend.Open {
	return func(ctx context.Context) (backend.Store, error) {
		app := NewApp(WithDatabase(url))
		if err := app.openStorage(ctx, false); err != nil {
			if app.storage != nil {
				_ = app.storage.Close()
			}
			return nil, err
		}
		return app.Backend(), nil
	}
}
func BenchmarkSQLiteHistory(t *testing.B) {
	backendtest.BenchmarkHistory(t, sqlOpener(filepath.Join(t.TempDir(), "db")))
}
func TestSQLiteContract(t *testing.T) { runSQLContract(t, filepath.Join(t.TempDir(), "db")) }

type portableHandle struct {
	backend.Store
	closes int
}

func (h *portableHandle) Close() error { h.closes++; return h.Store.Close() }

func TestBackendLifecycle(t *testing.T) {
	ctx := t.Context()
	for _, open := range []backend.Open{nil, func(context.Context) (backend.Store, error) { return nil, nil }, func(context.Context) (backend.Store, error) { return nil, context.Canceled }} {
		require.Error(t, NewApp(WithBackend(open)).Start(ctx))
		_, err := OpenProducer(ctx, WithBackend(open))
		require.Error(t, err)
	}
	path := filepath.Join(t.TempDir(), "backend.db")
	var handles []*portableHandle
	opt := WithBackend(func(c context.Context) (backend.Store, error) {
		app := NewApp(WithBackend(nil), WithDatabase(path))
		if err := app.openStorage(c, false); err != nil {
			return nil, err
		}
		h := &portableHandle{Store: app.Backend()}
		handles = append(handles, h)
		return h, nil
	})
	app := NewApp(WithDatabase(""), opt)
	for range 2 {
		require.NoError(t, app.Start(ctx))
		require.Nil(t, app.Storage())
		require.Same(t, handles[len(handles)-1], app.Backend())
		require.NoError(t, app.Shutdown(ctx))
		require.NoError(t, app.Shutdown(ctx))
	}
	app.config.open = func(context.Context) (backend.Store, error) { return nil, context.Canceled }
	require.ErrorIs(t, app.Start(ctx), context.Canceled)
	p, err := OpenProducer(ctx, opt)
	require.NoError(t, err)
	require.NoError(t, p.Shutdown(ctx))
	require.Len(t, handles, 3)
	for _, h := range handles {
		require.Equal(t, 1, h.closes)
	}
}
