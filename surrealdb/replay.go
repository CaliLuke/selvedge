package surrealdb

import (
	"context"
	"encoding/hex"
	"fmt"
	"strconv"

	b "github.com/CaliLuke/selvedge/backend"
)

// A header has at most three transitions. Its immutable values stay in
// sv_value and sv_reservation. The small previous state contains no bytes.
type versionedHeader struct {
	b.HistoryEntry
	Issued, Filled, Delivered int64
	Pending                   *b.HistoryEntry
}

func (h *versionedHeader) at(rev int64) *b.HistoryEntry {
	if h == nil || h.Issued > rev {
		return nil
	}
	if h.Filled > rev {
		return h.Pending
	}
	v := h.HistoryEntry
	if h.Delivered > rev {
		v.DeliveredSeq = 0
	}
	return &v
}

func (s *store) OpenReplay(ctx context.Context, id string) (*b.ReplayHead, error) {
	return read(ctx, s, func(t *transaction) *b.ReplayHead {
		d := t.get(id)
		if d == nil {
			return nil
		}
		return &b.ReplayHead{Instance: new(d.Instance), CancelRequested: d.Cancel, Revision: d.Revision, Commands: d.Commands, Events: d.LastID}
	})
}

func (s *store) ReplayKey(ctx context.Context, p b.ReplayPoint, key string) (*b.HistoryEntry, error) {
	return read(ctx, s, func(t *transaction) *b.HistoryEntry {
		return lookup[versionedHeader](t, "sv_history", pair(p.InstanceID, key)).at(p.Revision)
	})
}

// The record ID itself is the ordered index. A range read seeks directly
// to the cursor and never needs a table-wide ORDER BY or a growing offset.
func number(n int64) string                  { return fmt.Sprintf("%019d", n) }
func replayPrefix(id, kind string) string    { return encode(id) + "." + kind + "." }
func replayRange(prefix, after string) []any { return []any{prefix + after + "!", prefix + "~"} }

const orderedRange = "type::record('sv_replay',$args[0]..$args[1])"

func (t *transaction) orderHeader(id string, h *versionedHeader, key string) {
	t.put("sv_replay", replayPrefix(id, "i")+number(h.ID), key, fields{"issued": h.Issued})
	order := replayPrefix(id, "c") + number(h.Seq)
	if h.Seq == 0 {
		order = replayPrefix(id, "l") + hex.EncodeToString([]byte(h.ActivityID))
	}
	t.put("sv_replay", order, key, fields{"issued": h.Issued})
}

func (s *store) ReplayPage(ctx context.Context, p b.ReplayPoint, cur b.HistoryCursor) ([]b.HistoryEntry, error) {
	var prefix, after string
	switch cur.Order {
	case b.Commands:
		prefix, after = replayPrefix(p.InstanceID, "c"), number(cur.After)
	case b.Lifecycle:
		prefix, after = replayPrefix(p.InstanceID, "l"), hex.EncodeToString([]byte(cur.Key))
	case b.Insertion:
		prefix, after = replayPrefix(p.InstanceID, "i"), number(cur.After)
	default:
		return nil, fmt.Errorf("unknown history order %d", cur.Order)
	}
	return read(ctx, s, func(t *transaction) []b.HistoryEntry {
		args := append(replayRange(prefix, after), p.Revision)
		keys := selectRows[string](t, "SELECT VALUE payload FROM "+orderedRange+" WHERE issued<=$args[2] LIMIT 32", args...)
		if len(keys) == 0 {
			return nil
		}
		rows := selectRows[versionedHeader](t, "SELECT VALUE payload FROM $args[0].map(|$k| type::record('sv_history',$k))", keys)
		index := make(map[string]*versionedHeader, len(rows))
		for i := range rows {
			index[pair(p.InstanceID, rows[i].ActivityID)] = &rows[i]
		}
		page := make([]b.HistoryEntry, len(keys))
		for i, k := range keys {
			h := index[k].at(p.Revision)
			if h == nil {
				t.err = fmt.Errorf("incomplete history index for %q", p.InstanceID)
				return nil
			}
			page[i] = *h
		}
		return page
	})
}

type signalVersion struct {
	b.SignalPosition
	Delivered, Consumed int64
}

func (t *transaction) indexSignal(v *b.Signal, pos b.SignalPosition, rev int64) {
	if v.DeliveredSeq == 0 {
		return
	}
	id := number(v.ID)
	key := replayPrefix(v.InstanceID, "s") + id
	stamped := signalVersion{SignalPosition: pos, Delivered: rev, Consumed: rev}
	if prev := lookup[signalVersion](t, "sv_replay", key); prev != nil {
		stamped.Delivered = prev.Delivered
		if prev.ConsumedSeq > 0 {
			stamped.Consumed = prev.Consumed
		}
	}
	t.put("sv_replay", key, stamped, fields{"issued": stamped.Delivered})
	t.put("sv_replay", replayPrefix(v.InstanceID, "s"+encode(v.Channel))+id, v.ID, fields{"issued": stamped.Delivered, "used": stamped.Consumed, "delivery": v.DeliveredSeq, "consumption": v.ConsumedSeq})
}

func (s *store) ReplaySignals(ctx context.Context, p b.ReplayPoint, after int64) ([]b.SignalPosition, error) {
	return read(ctx, s, func(t *transaction) []b.SignalPosition {
		args := append(replayRange(replayPrefix(p.InstanceID, "s"), number(after)), p.Revision)
		rows := selectRows[signalVersion](t, "SELECT VALUE payload FROM "+orderedRange+" WHERE issued<=$args[2] LIMIT 32", args...)
		out := make([]b.SignalPosition, len(rows))
		for i, v := range rows {
			out[i] = v.SignalPosition
			if v.Consumed > p.Revision {
				out[i].ConsumedSeq = 0
			}
		}
		return out
	})
}

func (s *store) ReplaySignalStats(ctx context.Context, p b.ReplayPoint, channel string, seq int64) (b.SignalStats, error) {
	return read(ctx, s, func(t *transaction) b.SignalStats {
		args := append(replayRange(replayPrefix(p.InstanceID, "s"+encode(channel)), ""), p.Revision, seq)
		const visible = " FROM " + orderedRange + " WHERE issued<=$args[2] AND delivery<=$args[3] AND (used>$args[2] OR consumption=0 OR consumption>$args[3])"
		var out b.SignalStats
		first := selectRows[int64](t, "SELECT VALUE payload"+visible+" LIMIT 1", args...)
		if len(first) == 0 {
			return out
		}
		out.FirstID = first[0]
		n := t.query("SELECT VALUE <string>count()"+visible+" GROUP ALL", args...)
		if len(n) == 1 {
			out.Count, t.err = strconv.Atoi(n[0])
		} else if t.err == nil {
			t.err = fmt.Errorf("invalid signal count for %q", p.InstanceID)
		}
		return out
	})
}
