CREATE TABLE selling_candidate_versions (
    id TEXT NOT NULL,
    channel TEXT NOT NULL,
    model TEXT NOT NULL,
    input_currency TEXT NOT NULL,
    input_minor BIGINT NOT NULL,
    cached_input_currency TEXT NOT NULL,
    cached_input_minor BIGINT NOT NULL,
    output_currency TEXT NOT NULL,
    output_minor BIGINT NOT NULL,
    effective_at BIGINT NOT NULL,
    official TEXT NOT NULL,
    discount TEXT NOT NULL,
    CONSTRAINT selling_candidate_versions_pkey PRIMARY KEY (id),
    CONSTRAINT selling_candidate_versions_effective_key UNIQUE (channel, model, effective_at),
    CONSTRAINT selling_candidate_versions_id_check CHECK (id <> ''),
    CONSTRAINT selling_candidate_versions_channel_check CHECK (channel <> ''),
    CONSTRAINT selling_candidate_versions_model_check CHECK (model <> ''),
    CONSTRAINT selling_candidate_versions_official_check CHECK (official <> ''),
    CONSTRAINT selling_candidate_versions_discount_check CHECK (discount <> ''),
    CONSTRAINT selling_candidate_versions_input_currency_check CHECK (input_currency IN ('USD', 'CNY')),
    CONSTRAINT selling_candidate_versions_cached_currency_check CHECK (cached_input_currency IN ('USD', 'CNY')),
    CONSTRAINT selling_candidate_versions_output_currency_check CHECK (output_currency IN ('USD', 'CNY')),
    CONSTRAINT selling_candidate_versions_currency_same_check CHECK (input_currency = cached_input_currency AND cached_input_currency = output_currency),
    CONSTRAINT selling_candidate_versions_input_minor_check CHECK (input_minor >= 0),
    CONSTRAINT selling_candidate_versions_cached_minor_check CHECK (cached_input_minor >= 0),
    CONSTRAINT selling_candidate_versions_output_minor_check CHECK (output_minor >= 0),
    CONSTRAINT selling_candidate_versions_effective_at_check CHECK (effective_at >= 0)
);

CREATE TRIGGER selling_candidate_versions_reject_update BEFORE UPDATE ON selling_candidate_versions FOR EACH ROW EXECUTE FUNCTION pricing_reject_mutation();
CREATE TRIGGER selling_candidate_versions_reject_delete BEFORE DELETE ON selling_candidate_versions FOR EACH ROW EXECUTE FUNCTION pricing_reject_mutation();
CREATE TRIGGER selling_candidate_versions_reject_truncate BEFORE TRUNCATE ON selling_candidate_versions FOR EACH STATEMENT EXECUTE FUNCTION pricing_reject_mutation();
