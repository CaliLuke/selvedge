package selvedge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"reflect"
	"slices"

	"github.com/CaliLuke/selvedge/backend"
	"github.com/CaliLuke/selvedge/internal/replay"
)

// FindInstancesOptions filters and pages instances for App.FindInstancesWithOptions.
type FindInstancesOptions = backend.ListInstancesOptions

// RecordedHistory is a portable snapshot of the inputs needed to replay one instance.
type RecordedHistory struct {
	Format   string           `json:"format"`
	Instance RecordedInstance `json:"instance"`
	Events   []RecordedEvent  `json:"events"`
	Signals  []RecordedSignal `json:"signals"`
}

// RecordedInstance contains durable workflow metadata without execution ownership.
type RecordedInstance struct {
	InstanceID       string          `json:"instance_id"`
	WorkflowName     string          `json:"workflow_name"`
	Status           WorkflowStatus  `json:"status"`
	Input            json.RawMessage `json:"input,omitempty"`
	Output           json.RawMessage `json:"output,omitempty"`
	CancelRequested  bool            `json:"cancel_requested"`
	CancelReason     string          `json:"cancel_reason"`
	ParentInstanceID string          `json:"parent_instance_id"`
	ParentKey        string          `json:"parent_key"`
}

// RecordedEvent contains one command or workflow-close history row.
type RecordedEvent struct {
	Seq          int64           `json:"seq"`
	Key          string          `json:"key"`
	Command      string          `json:"command"`
	EventType    string          `json:"event_type"`
	Data         json.RawMessage `json:"data,omitempty"`
	DataType     string          `json:"data_type"`
	Binary       []byte          `json:"binary"`
	Reservation  json.RawMessage `json:"reservation,omitempty"`
	DeliveredSeq int64           `json:"delivered_seq"`
}

// RecordedSignal preserves delivery and consumption positions without its payload.
type RecordedSignal struct {
	ID           int64  `json:"id"`
	Channel      string `json:"channel"`
	DeliveredSeq int64  `json:"delivered_seq"`
	ConsumedSeq  int64  `json:"consumed_seq"`
}

// ErrUnsupportedHistoryFormat rejects unknown history formats or versions.
var ErrUnsupportedHistoryFormat = errors.New("unsupported history format")

// ReplayOutcomeError reports a workflow close that differs from its recorded outcome.
type ReplayOutcomeError struct {
	InstanceID                     string
	RecordedStatus, ReplayedStatus WorkflowStatus
	Recorded, Replayed             json.RawMessage
}

func (e *ReplayOutcomeError) Error() string {
	return fmt.Sprintf("workflow outcome changed for %s (%s to %s)", e.InstanceID, e.RecordedStatus, e.ReplayedStatus)
}

// ReplayError preserves both the replay divergence and the live workflow error.
type ReplayError struct {
	InstanceID  string
	Divergence  error
	WorkflowErr error
}

func (e *ReplayError) Error() string {
	s := fmt.Sprintf("replay of %s diverged: %v", e.InstanceID, e.Divergence)
	if e.WorkflowErr != nil {
		s += "; workflow returned: " + e.WorkflowErr.Error()
	}
	return s
}

// Unwrap exposes the divergence and original Go error for errors.Is and errors.As.
func (e *ReplayError) Unwrap() []error {
	causes := make([]error, 0, 2)
	if e.Divergence != nil {
		causes = append(causes, e.Divergence)
	}
	if e.WorkflowErr != nil {
		causes = append(causes, e.WorkflowErr)
	}
	return causes
}

// ParseHistory strictly decodes the portable Selvedge history format.
func ParseHistory(data []byte) (*RecordedHistory, error) {
	// Read the discriminator before applying the supported version's field schema.
	var header struct {
		Format string `json:"format"`
	}
	if err := json.Unmarshal(data, &header); err != nil {
		return nil, err
	}
	if header.Format != historyFormat {
		return nil, ErrUnsupportedHistoryFormat
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var history RecordedHistory
	if err := decoder.Decode(&history); err != nil {
		return nil, err
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err != nil {
			return nil, err
		}
		return nil, errors.New("history contains trailing JSON")
	}
	if _, err := indexRecording(&history); err != nil {
		return nil, err
	}
	return &history, nil
}

// ReplayHistory checks registered code against a history without live storage or activities.
func ReplayHistory(ctx context.Context, app *App, history *RecordedHistory) error {
	source, err := indexRecording(history)
	if err != nil {
		return err
	}
	snapshot, err := replay.OpenSnapshot(ctx, source, history.Instance.InstanceID)
	if err != nil {
		return err
	}
	return verifySnapshot(ctx, app, snapshot)
}

// ReplayInstance checks the registered code against one frozen instance.
// Payloads are read as commands are reached, without a portable export.
func ReplayInstance(ctx context.Context, app *App, id string) error {
	snapshot, err := openSnapshot(ctx, app, id)
	if err != nil {
		return err
	}
	if err := validateRecordedInstance(recordedInstance(snapshot)); err != nil {
		return err
	}
	return verifySnapshot(ctx, app, snapshot)
}

func verifySnapshot(ctx context.Context, app *App, s *replay.Snapshot) error {
	inst := recordedInstance(s)
	app.workflowRunnersMu.RLock()
	runner, registered := app.workflowRunners[inst.WorkflowName]
	app.workflowRunnersMu.RUnlock()
	if !registered {
		return &WorkflowNotRegisteredError{WorkflowName: inst.WorkflowName}
	}
	execution, divergence := new(replay.Engine).Replay(ctx, inst.InstanceID, runner, s, replay.VerifyPurpose)
	if execution == nil {
		return divergence
	}
	defer execution.Close()
	workflowErr := execution.WorkflowErr
	if divergence == nil && inst.Status != StatusRunning {
		if execution.Stopped {
			divergence = &NondeterminismError{Seq: execution.Position, Reason: "replay needs input not in the recorded history"}
		} else {
			if inst.Status == StatusFailed || inst.Status == StatusCancelled {
				failed, err := s.Failure(ctx)
				if err != nil {
					return err
				}
				if failed != nil {
					inst.Output = failed.EventData
				}
			}
			divergence = checkReplayOutcome(inst, execution.Result, workflowErr)
		}
	}
	if divergence != nil {
		return &ReplayError{InstanceID: inst.InstanceID, Divergence: divergence, WorkflowErr: workflowErr}
	}
	return nil
}

const historyFormat = "selvedge.history/v1"

func validateRecordedInstance(inst RecordedInstance) error {
	if inst.InstanceID == "" || inst.WorkflowName == "" {
		return errors.New("history requires instance and workflow names")
	}
	switch inst.Status {
	case StatusRunning, StatusCompleted, StatusFailed, StatusCancelled:
	default:
		return fmt.Errorf("invalid recorded workflow status %q", inst.Status)
	}

	return nil
}

func checkReplayOutcome(inst RecordedInstance, result any, workflowErr error) error {
	status := StatusCompleted
	var data json.RawMessage
	if workflowErr == nil {
		encoded, err := json.Marshal(result)
		if err != nil {
			workflowErr = fmt.Errorf("failed to serialize result: %w", err)
		} else {
			data = encoded
		}
	}
	if workflowErr != nil {
		status = StatusFailed
		if errors.Is(workflowErr, context.Canceled) && inst.CancelRequested {
			status = StatusCancelled
		}
		data = encodeError(workflowErr)
	}
	recorded := inst.Output
	matched := false
	switch inst.Status {
	case StatusCompleted:
		matched = status == StatusCompleted && replayJSONEqual(recorded, data)
	case StatusFailed:
		var original, replayed errorEnvelope
		matched = status == StatusFailed && json.Unmarshal(recorded, &original) == nil && json.Unmarshal(data, &replayed) == nil && original.Kind == replayed.Kind && original.Message == replayed.Message
	case StatusCancelled:
		matched = status == StatusCancelled
	}
	if matched {
		return nil
	}
	return &ReplayOutcomeError{InstanceID: inst.InstanceID, RecordedStatus: inst.Status, ReplayedStatus: status, Recorded: slices.Clone(recorded), Replayed: slices.Clone(data)}
}
func replayJSONEqual(a, b []byte) bool {
	if !json.Valid(a) || !json.Valid(b) {
		return false
	}
	var left, right any
	decode := func(data []byte, value *any) error {
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.UseNumber()
		return decoder.Decode(value)
	}
	return decode(a, &left) == nil && decode(b, &right) == nil && replayValuesEqual(left, right)
}

// Compare numbers exactly, while treating equivalent JSON numeric spellings alike.
func replayValuesEqual(left, right any) bool {
	switch a := left.(type) {
	case json.Number:
		b, ok := right.(json.Number)
		if !ok {
			return false
		}
		ar, aok := new(big.Rat).SetString(string(a))
		br, bok := new(big.Rat).SetString(string(b))
		return aok && bok && ar.Cmp(br) == 0
	case []any:
		b, ok := right.([]any)
		if !ok || len(a) != len(b) {
			return false
		}
		for i := range a {
			if !replayValuesEqual(a[i], b[i]) {
				return false
			}
		}
		return true
	case map[string]any:
		b, ok := right.(map[string]any)
		if !ok || len(a) != len(b) {
			return false
		}
		for key, value := range a {
			other, exists := b[key]
			if !exists || !replayValuesEqual(value, other) {
				return false
			}
		}
		return true
	default:
		return reflect.DeepEqual(left, right)
	}
}
