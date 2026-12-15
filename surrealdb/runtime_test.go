package surrealdb_test

import (
	"bytes"
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	sv "github.com/CaliLuke/selvedge"
	"github.com/CaliLuke/selvedge/surrealdb"
)

func TestEmbeddedRuntime(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var calls atomic.Int32
	double := sv.DefineActivity("double", func(_ context.Context, n int) (int, error) { calls.Add(1); return n * 2, nil })
	workflow := sv.DefineWorkflow("sum", func(c *sv.WorkflowContext, n int) (int, error) {
		v, err := double.Execute(c, n)
		if err != nil {
			return 0, err
		}
		extra, err := sv.Receive[int](c, "extra")
		if err != nil {
			return 0, err
		}
		if err := sv.Sleep(c, 20*time.Millisecond); err != nil {
			return 0, err
		}
		if err := sv.SetQueryHandler(c, "sum", func() (int, error) { return v + extra, nil }); err != nil {
			return 0, err
		}
		return v + extra, nil
	})
	path := t.TempDir()
	opt := sv.WithBackend(surrealdb.New("surrealkv://" + path))
	start := func() *sv.App {
		app := sv.NewApp(opt, sv.WithTimerCheckInterval(10*time.Millisecond), sv.WithWorkflowResumptionInterval(10*time.Millisecond), sv.WithMaxPollInterval(30*time.Millisecond), sv.WithWaitPollInterval(20*time.Millisecond))
		require.NoError(t, sv.RegisterActivity(app, double))
		sv.RegisterWorkflow(app, workflow)
		require.NoError(t, app.Start(ctx))
		t.Cleanup(func() { require.NoError(t, app.Shutdown(context.Background())) })
		require.NotNil(t, app.Backend())
		require.Nil(t, app.Storage())
		return app
	}
	app := start()
	producer, err := sv.OpenProducer(ctx, sv.WithBackend(surrealdb.New(path)))
	require.NoError(t, err)
	id, err := producer.StartWorkflowByName(ctx, "sum", 20)
	require.NoError(t, err)
	require.NoError(t, producer.Shutdown(ctx))
	require.Eventually(t, func() bool {
		snap, err := app.Backend().ReadSnapshot(ctx, id)
		return err == nil && snap != nil && snap.Instance.LeaseOwner == "" && !snap.Instance.Runnable && len(snap.History) > 0 && calls.Load() == 1
	}, 8*time.Second, 20*time.Millisecond)
	require.NoError(t, app.Shutdown(ctx))
	app = start()
	require.NoError(t, app.Signal(ctx, id, "extra", 2))
	result, err := sv.WaitWorkflow[int](ctx, app, id)
	require.NoError(t, err)
	require.NoError(t, result.Error)
	require.Equal(t, 42, result.Output)
	require.NoError(t, app.Shutdown(ctx))
	app = start()
	sum, err := sv.Query[int](ctx, app, id, "sum")
	require.NoError(t, err)
	require.Equal(t, 42, sum)
	var out bytes.Buffer
	require.NoError(t, sv.ExportHistoryTo(ctx, app, id, &out))
	history, err := sv.ExportHistory(ctx, app, id)
	require.NoError(t, err)
	data, err := json.Marshal(history)
	require.NoError(t, err)
	require.Equal(t, data, out.Bytes())
	parsed, err := sv.ParseHistory(out.Bytes())
	require.NoError(t, err)
	require.NoError(t, sv.ReplayHistory(ctx, app, parsed))
	require.NoError(t, sv.ReplayInstance(ctx, app, id))
	require.Equal(t, int32(1), calls.Load())
}
