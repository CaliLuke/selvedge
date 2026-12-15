package backend

import "time"

// HistoryEntry fixes the identity and visibility of one history row at the
// start of a replay. PayloadBytes includes the reservation and binary value.
type HistoryEntry struct {
	ID, Seq, DeliveredSeq int64
	ActivityID, Command   string
	EventType             HistoryEventType
	DataType              string
	CreatedAt             time.Time
	HasData, HasBinary    bool
	PayloadBytes          int64
}

// Entry describes a row without retaining its payload.
func (h *HistoryEvent) Entry() HistoryEntry {
	return HistoryEntry{ID: h.ID, Seq: h.Seq, DeliveredSeq: h.DeliveredSeq, ActivityID: h.ActivityID, Command: h.Command, EventType: h.EventType, DataType: h.DataType, CreatedAt: h.CreatedAt.UTC(),
		HasData: h.EventData != nil, HasBinary: h.EventDataBinary != nil,
		PayloadBytes: int64(len(h.EventData) + len(h.EventDataBinary) + len(h.ReservationData))}
}
