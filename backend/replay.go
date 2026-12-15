package backend

import "context"

// ReplayHead is a detached point in time. Opening one must not scan history,
// retain a transaction, or hold a lock across calls. Counts include only
// committed rows. Events includes lifecycle rows, Commands excludes them.
type ReplayHead struct {
	Instance         *WorkflowInstance
	CancelRequested  bool
	Revision         int64
	Events, Commands int64
}

// ReplayPoint selects the visibility of mutable history and signal fields.
// CurrentRevision is only for checking live writes made during an attempt.
type ReplayPoint struct {
	InstanceID string
	Revision   int64
}

const CurrentRevision int64 = 1<<63 - 1
const ReplayPageSize = 32

type HistoryOrder uint8

const (
	Commands  HistoryOrder = iota // positive sequence, gaps allowed
	Lifecycle                     // sequence zero, bytewise activity key order
	Insertion                     // all events in ID order
)

// HistoryCursor is exclusive. After is the sequence or ID. Lifecycle uses Key.
type HistoryCursor struct {
	Order HistoryOrder
	After int64
	Key   string
}

type SignalStats struct {
	Count   int
	FirstID int64
}

// ReplayReader returns at most ReplayPageSize headers per page. A short
// page indicates EOF. Later writes must never change an earlier view.
// Key lookups return nil when absent. SignalStats reports signals delivered
// but not consumed at the supplied command position within the view.
type ReplayReader interface {
	OpenReplay(context.Context, string) (*ReplayHead, error)
	ReplayPage(context.Context, ReplayPoint, HistoryCursor) ([]HistoryEntry, error)
	ReplayKey(context.Context, ReplayPoint, string) (*HistoryEntry, error)
	ReplaySignals(context.Context, ReplayPoint, int64) ([]SignalPosition, error)
	ReplaySignalStats(context.Context, ReplayPoint, string, int64) (SignalStats, error)
}
