-- migrate:up

-- Existing rows form revision zero. Capture only the transitions that
-- change visibility. Results and reservation bytes are immutable.
ALTER TABLE workflow_instances ADD COLUMN replay_revision BIGINT NOT NULL DEFAULT 0;
ALTER TABLE workflow_instances ADD COLUMN history_count BIGINT NOT NULL DEFAULT 0;
ALTER TABLE workflow_instances ADD COLUMN command_count BIGINT NOT NULL DEFAULT 0;
ALTER TABLE workflow_history ADD COLUMN issued_rev BIGINT NOT NULL DEFAULT 0;
ALTER TABLE workflow_history ADD COLUMN filled_rev BIGINT NOT NULL DEFAULT 0;
ALTER TABLE workflow_history ADD COLUMN delivered_rev BIGINT NOT NULL DEFAULT 0;
ALTER TABLE workflow_history ADD COLUMN pending_type TEXT;
ALTER TABLE workflow_history ADD COLUMN pending_encoding TEXT;
ALTER TABLE workflow_signals ADD COLUMN delivered_rev BIGINT NOT NULL DEFAULT 0;
ALTER TABLE workflow_signals ADD COLUMN consumed_rev BIGINT NOT NULL DEFAULT 0;

CREATE INDEX idx_history_insertion ON workflow_history(instance_id,id);
CREATE INDEX idx_history_lifecycle ON workflow_history(instance_id,activity_id) WHERE COALESCE(seq,0)=0;
CREATE INDEX idx_signal_insertion ON workflow_signals(instance_id,id);
UPDATE workflow_instances SET
    history_count=(SELECT count(*) FROM workflow_history h WHERE h.instance_id=workflow_instances.instance_id),
    command_count=(SELECT count(*) FROM workflow_history h WHERE h.instance_id=workflow_instances.instance_id AND seq>0);

CREATE TRIGGER replay_issue AFTER INSERT ON workflow_history
BEGIN
    UPDATE workflow_instances SET replay_revision=replay_revision+1,
        history_count=history_count+1, command_count=command_count+CASE WHEN NEW.seq>0 THEN 1 ELSE 0 END WHERE instance_id=NEW.instance_id;
    UPDATE workflow_history SET issued_rev=(SELECT replay_revision FROM workflow_instances WHERE instance_id=NEW.instance_id) WHERE id=NEW.id;
END;

CREATE TRIGGER replay_history AFTER UPDATE OF event_data,event_data_binary,delivered_seq ON workflow_history
BEGIN
    UPDATE workflow_instances SET replay_revision=replay_revision+1 WHERE instance_id=NEW.instance_id;
    UPDATE workflow_history SET filled_rev=CASE WHEN OLD.event_data IS NULL AND OLD.event_data_binary IS NULL AND (NEW.event_data IS NOT NULL OR NEW.event_data_binary IS NOT NULL) THEN (SELECT replay_revision FROM workflow_instances WHERE instance_id=NEW.instance_id) ELSE OLD.filled_rev END,
        pending_type=CASE WHEN OLD.event_data IS NULL AND OLD.event_data_binary IS NULL AND (NEW.event_data IS NOT NULL OR NEW.event_data_binary IS NOT NULL) THEN OLD.event_type ELSE OLD.pending_type END,
        pending_encoding=CASE WHEN OLD.event_data IS NULL AND OLD.event_data_binary IS NULL AND (NEW.event_data IS NOT NULL OR NEW.event_data_binary IS NOT NULL) THEN OLD.data_type ELSE OLD.pending_encoding END,
        delivered_rev=CASE WHEN OLD.delivered_seq IS NULL AND NEW.delivered_seq IS NOT NULL THEN (SELECT replay_revision FROM workflow_instances WHERE instance_id=NEW.instance_id) ELSE OLD.delivered_rev END WHERE id=NEW.id;
END;

CREATE TRIGGER replay_signal_insert AFTER INSERT ON workflow_signals WHEN (NEW.delivered_seq IS NOT NULL)
BEGIN
    UPDATE workflow_instances SET replay_revision=replay_revision+1 WHERE instance_id=NEW.instance_id;
    UPDATE workflow_signals SET delivered_rev=(SELECT replay_revision FROM workflow_instances WHERE instance_id=NEW.instance_id), consumed_rev=(SELECT replay_revision FROM workflow_instances WHERE instance_id=NEW.instance_id) WHERE id=NEW.id;
END;

CREATE TRIGGER replay_signal AFTER UPDATE OF delivered_seq,consumed_seq ON workflow_signals
BEGIN
    UPDATE workflow_instances SET replay_revision=replay_revision+1 WHERE instance_id=NEW.instance_id;
    UPDATE workflow_signals SET delivered_rev=CASE WHEN OLD.delivered_seq IS NULL AND NEW.delivered_seq IS NOT NULL THEN (SELECT replay_revision FROM workflow_instances WHERE instance_id=NEW.instance_id) ELSE OLD.delivered_rev END,
        consumed_rev=CASE WHEN OLD.consumed_seq IS NULL AND NEW.consumed_seq IS NOT NULL THEN (SELECT replay_revision FROM workflow_instances WHERE instance_id=NEW.instance_id) ELSE OLD.consumed_rev END WHERE id=NEW.id;
END;

-- migrate:down

DROP TRIGGER replay_issue;
DROP TRIGGER replay_history;
DROP TRIGGER replay_signal_insert;
DROP TRIGGER replay_signal;
DROP INDEX idx_history_insertion;
DROP INDEX idx_history_lifecycle;
DROP INDEX idx_signal_insertion;
ALTER TABLE workflow_instances DROP COLUMN replay_revision;
ALTER TABLE workflow_instances DROP COLUMN history_count;
ALTER TABLE workflow_instances DROP COLUMN command_count;
ALTER TABLE workflow_history DROP COLUMN issued_rev;
ALTER TABLE workflow_history DROP COLUMN filled_rev;
ALTER TABLE workflow_history DROP COLUMN delivered_rev;
ALTER TABLE workflow_history DROP COLUMN pending_type;
ALTER TABLE workflow_history DROP COLUMN pending_encoding;
ALTER TABLE workflow_signals DROP COLUMN delivered_rev;
ALTER TABLE workflow_signals DROP COLUMN consumed_rev;
