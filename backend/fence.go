package backend

import "context"

type fenceKey struct{}

// ContextWithFence carries the execution token for status and subscription writes.
func ContextWithFence(ctx context.Context, f Fence) context.Context {
	return context.WithValue(ctx, fenceKey{}, f)
}

// ContextFence returns the guard for instance and timer metadata writes.
func ContextFence(ctx context.Context, id string) *Fence {
	f, ok := ctx.Value(fenceKey{}).(Fence)
	if !ok || f.InstanceID != id {
		return &Fence{}
	}
	return &f
}

type commitCheckKey struct{}

// ContextWithCommitCheck checks the holder's monotonic belief before guarded commits.
func ContextWithCommitCheck(ctx context.Context, check func() error) context.Context {
	return context.WithValue(ctx, commitCheckKey{}, check)
}

type fenceRejectionKey struct{}

// ContextWithFenceRejection makes rejected commits fatal to their execution.
func ContextWithFenceRejection(ctx context.Context, reject func(error)) context.Context {
	return context.WithValue(ctx, fenceRejectionKey{}, reject)
}

// RejectFence reports a stale workflow write to its execution and returns ErrFenced.
func RejectFence(ctx context.Context) error {
	if reject, ok := ctx.Value(fenceRejectionKey{}).(func(error)); ok {
		reject(ErrFenced)
	}
	return ErrFenced
}

// CheckCommit checks the local execution deadline before a fenced mutation.
// Backends must also verify the stored owner and epoch atomically with the write.
func CheckCommit(ctx context.Context) error {
	if check, ok := ctx.Value(commitCheckKey{}).(func() error); ok {
		return check()
	}
	return ctx.Err()
}
