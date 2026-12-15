package replay

import "github.com/CaliLuke/selvedge/backend"

// Only the lease holder can advance delivery and consumption positions.
// It sees its own commits. Read-only execution always uses the frozen point.
func (ec *ExecutionContext) deliveryPoint() backend.ReplayPoint {
	p := ec.stream.s.point()
	if !ec.queryMode {
		p.Revision = backend.CurrentRevision
	}
	return p
}

func (ec *ExecutionContext) Delivered(key string) bool {
	ec.mu.Lock()
	seq := ec.seq
	candidate := ec.overlay
	ec.mu.Unlock()
	if candidate != nil {
		for _, k := range candidate.HistoryKeys {
			if k == key {
				return true
			}
		}
	}
	if ec.stream == nil {
		return false
	}
	h, err := ec.stream.s.reader.ReplayKey(ec.ctx, ec.deliveryPoint(), key)
	if err != nil {
		_ = ec.failRead(err)
		return false
	}
	return h != nil && h.DeliveredSeq > 0 && h.DeliveredSeq <= seq
}

func (ec *ExecutionContext) signalStats(channel string) backend.SignalStats {
	if ec.stream == nil {
		return backend.SignalStats{}
	}
	v, err := ec.stream.s.reader.ReplaySignalStats(ec.ctx, ec.deliveryPoint(), channel, ec.Position())
	if err != nil {
		_ = ec.failRead(err)
		return backend.SignalStats{}
	}
	return v
}

func (ec *ExecutionContext) PendingSignals(channel string) int {
	n := ec.signalStats(channel).Count
	ec.mu.Lock()
	defer ec.mu.Unlock()
	if ec.overlay != nil {
		for _, p := range ec.overlay.Signals {
			if p.Channel == channel {
				n++
			}
		}
	}
	return n
}
func (ec *ExecutionContext) NextDeliveredSignal(channel string) (int64, error) {
	id := ec.signalStats(channel).FirstID
	return id, ec.readFailure()
}

// WithDeliveryCandidate evaluates fn against a temporary delivery overlay. Even
// a panic clears it before the coroutine reports the failure. A nil batch runs
// the W2 pre-check with the same predicate guard and no overlay.
func (ec *ExecutionContext) WithDeliveryCandidate(b *backend.DeliveryBatch, fn func() bool) bool {
	ec.mu.Lock()
	ec.overlay = b
	ec.mu.Unlock()
	ec.inPredicate.Store(true)
	defer func() { ec.inPredicate.Store(false); ec.mu.Lock(); ec.overlay = nil; ec.mu.Unlock() }()
	return fn()
}
