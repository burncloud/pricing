CREATE TABLE pending_auto_promotions (
    id BIGSERIAL,
    pending_id TEXT NOT NULL,
    channel TEXT NOT NULL,
    model TEXT NOT NULL,
    candidate_at BIGINT NOT NULL,
    selling_version_id TEXT NOT NULL,
    check_id TEXT NOT NULL,
    promoted_at BIGINT NOT NULL,
    CONSTRAINT pending_auto_promotions_pkey PRIMARY KEY (id),
    CONSTRAINT pending_auto_promotions_pending_fkey FOREIGN KEY (pending_id) REFERENCES pending_confirmations (id),
    CONSTRAINT pending_auto_promotions_candidate_key UNIQUE (channel, model, candidate_at),
    CONSTRAINT pending_auto_promotions_pending_id_check CHECK (pending_id <> ''),
    CONSTRAINT pending_auto_promotions_channel_check CHECK (channel <> ''),
    CONSTRAINT pending_auto_promotions_model_check CHECK (model <> ''),
    CONSTRAINT pending_auto_promotions_selling_version_id_check CHECK (selling_version_id <> ''),
    CONSTRAINT pending_auto_promotions_check_id_check CHECK (check_id <> ''),
    CONSTRAINT pending_auto_promotions_candidate_at_check CHECK (candidate_at >= 0),
    CONSTRAINT pending_auto_promotions_promoted_at_check CHECK (promoted_at >= 0)
);

CREATE TRIGGER pending_auto_promotions_reject_update BEFORE UPDATE ON pending_auto_promotions FOR EACH ROW EXECUTE FUNCTION pricing_reject_mutation();
CREATE TRIGGER pending_auto_promotions_reject_delete BEFORE DELETE ON pending_auto_promotions FOR EACH ROW EXECUTE FUNCTION pricing_reject_mutation();
CREATE TRIGGER pending_auto_promotions_reject_truncate BEFORE TRUNCATE ON pending_auto_promotions FOR EACH STATEMENT EXECUTE FUNCTION pricing_reject_mutation();
