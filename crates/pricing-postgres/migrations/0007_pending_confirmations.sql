CREATE TABLE pending_confirmations (
    id TEXT NOT NULL,
    channel TEXT NOT NULL,
    model TEXT NOT NULL,
    candidate_at BIGINT,
    created_at BIGINT NOT NULL,
    reasons TEXT NOT NULL,
    CONSTRAINT pending_confirmations_pkey PRIMARY KEY (id),
    CONSTRAINT pending_confirmations_id_check CHECK (id <> ''),
    CONSTRAINT pending_confirmations_channel_check CHECK (channel <> ''),
    CONSTRAINT pending_confirmations_model_check CHECK (model <> ''),
    CONSTRAINT pending_confirmations_reasons_check CHECK (reasons <> ''),
    CONSTRAINT pending_confirmations_candidate_at_check CHECK (candidate_at IS NULL OR candidate_at >= 0),
    CONSTRAINT pending_confirmations_created_at_check CHECK (created_at >= 0)
);

CREATE TRIGGER pending_confirmations_reject_update BEFORE UPDATE ON pending_confirmations FOR EACH ROW EXECUTE FUNCTION pricing_reject_mutation();
CREATE TRIGGER pending_confirmations_reject_delete BEFORE DELETE ON pending_confirmations FOR EACH ROW EXECUTE FUNCTION pricing_reject_mutation();
CREATE TRIGGER pending_confirmations_reject_truncate BEFORE TRUNCATE ON pending_confirmations FOR EACH STATEMENT EXECUTE FUNCTION pricing_reject_mutation();
