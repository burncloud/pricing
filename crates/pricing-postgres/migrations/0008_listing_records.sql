CREATE TABLE listing_records (
    id BIGSERIAL,
    channel TEXT NOT NULL,
    model TEXT NOT NULL,
    action TEXT NOT NULL,
    reason TEXT NOT NULL,
    max_output_tokens BIGINT NOT NULL,
    acted_at BIGINT NOT NULL,
    CONSTRAINT listing_records_pkey PRIMARY KEY (id),
    CONSTRAINT listing_records_channel_check CHECK (channel <> ''),
    CONSTRAINT listing_records_model_check CHECK (model <> ''),
    CONSTRAINT listing_records_action_check CHECK (action IN ('listed', 'delisted')),
    CONSTRAINT listing_records_reason_check CHECK (reason <> ''),
    CONSTRAINT listing_records_max_output_tokens_check CHECK (max_output_tokens > 0),
    CONSTRAINT listing_records_acted_at_check CHECK (acted_at >= 0)
);

CREATE INDEX listing_records_channel_idx ON listing_records (channel, id);

CREATE TRIGGER listing_records_reject_update BEFORE UPDATE ON listing_records FOR EACH ROW EXECUTE FUNCTION pricing_reject_mutation();
CREATE TRIGGER listing_records_reject_delete BEFORE DELETE ON listing_records FOR EACH ROW EXECUTE FUNCTION pricing_reject_mutation();
CREATE TRIGGER listing_records_reject_truncate BEFORE TRUNCATE ON listing_records FOR EACH STATEMENT EXECUTE FUNCTION pricing_reject_mutation();
