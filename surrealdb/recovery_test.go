package surrealdb_test

import (
	"context"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	b "github.com/CaliLuke/selvedge/backend"
	"github.com/CaliLuke/selvedge/surrealdb"
)

// The child exits without closing the engine, after a committed multi-document
// write. A new process must recover both the parent reservation and the child.
func TestAbruptExit(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if path := os.Getenv("SELVEDGE_CRASH_FIXTURE"); path != "" {
		s, err := surrealdb.New(path)(ctx)
		require.NoError(t, err)
		require.NoError(t, s.CreateInstance(ctx, &b.WorkflowInstance{InstanceID: "parent", WorkflowName: "p", Status: b.StatusRunning, InputData: []byte("1")}))
		f, ok, err := s.AcquireLease(ctx, "parent", "old", time.Millisecond)
		require.NoError(t, err)
		require.True(t, ok)
		_, err = s.StartChild(ctx, &f, 1, "command", "child:c", &b.WorkflowInstance{InstanceID: "child", WorkflowName: "c", InputData: []byte("2")})
		require.NoError(t, err)
		os.Exit(23)
	}
	dir := t.TempDir()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestAbruptExit$")
	cmd.Env = append(os.Environ(), "SELVEDGE_CRASH_FIXTURE="+dir)
	log, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, "%s", log)
	require.Equal(t, 23, exit.ExitCode(), "%s", log)
	s, err := surrealdb.New(dir)(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	snap, err := s.ReadSnapshot(ctx, "parent")
	require.NoError(t, err)
	require.NotNil(t, snap)
	require.Len(t, snap.History, 1)
	require.Equal(t, "command", snap.History[0].ActivityID)
	child, err := s.GetInstance(ctx, "child")
	require.NoError(t, err)
	require.NotNil(t, child)
	require.Equal(t, "parent", child.ParentInstanceID)
	require.Equal(t, "command", child.ParentKey)
	fresh, ok, err := s.AcquireLease(ctx, "parent", "new", time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	require.Greater(t, fresh.Epoch, snap.Instance.LeaseEpoch)
	stale := b.Fence{InstanceID: "parent", Owner: "old", Epoch: snap.Instance.LeaseEpoch}
	require.ErrorIs(t, s.CloseInstance(ctx, stale, b.StatusCompleted, nil, nil), b.ErrFenced)
}

func TestHandleOwnership(t *testing.T) {
	ctx := t.Context()
	for _, bad := range []string{"", "mem://", "surrealkv://", "https://localhost", "test?sync=1s"} {
		_, err := surrealdb.New(bad)(ctx)
		require.Error(t, err)
	}
	open := surrealdb.New(t.TempDir())
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, err := open(cancelled)
	require.ErrorIs(t, err, context.Canceled)
	first, err := open(ctx)
	require.NoError(t, err)
	second, err := open(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, second.Close()) }()
	require.NoError(t, first.Close())
	require.NoError(t, first.Close())
	_, err = first.GetInstance(ctx, "x")
	require.ErrorIs(t, err, os.ErrClosed)
	_, err = second.GetInstance(ctx, "x")
	require.NoError(t, err)
	require.ErrorIs(t, second.CreateInstance(cancelled, &b.WorkflowInstance{InstanceID: "x"}), context.Canceled)
}
