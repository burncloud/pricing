CREATE TABLE discount_versions (
    id TEXT NOT NULL,
    channel TEXT NOT NULL,
    scope_kind TEXT NOT NULL,
    scope_model TEXT NOT NULL,
    numerator BIGINT NOT NULL,
    denominator BIGINT NOT NULL,
    effective_at BIGINT NOT NULL,
    origin TEXT NOT NULL,
    CONSTRAINT discount_versions_pkey PRIMARY KEY (id),
    CONSTRAINT discount_versions_effective_key UNIQUE (channel, scope_kind, scope_model, effective_at),
    CONSTRAINT discount_versions_id_check CHECK (id <> ''),
    CONSTRAINT discount_versions_channel_check CHECK (channel <> ''),
    CONSTRAINT discount_versions_origin_check CHECK (origin <> ''),
    CONSTRAINT discount_versions_scope_check CHECK ((scope_kind = 'channel' AND scope_model = '') OR (scope_kind = 'model' AND scope_model <> '')),
    CONSTRAINT discount_versions_numerator_check CHECK (numerator >= 0),
    CONSTRAINT discount_versions_denominator_check CHECK (denominator > 0),
    CONSTRAINT discount_versions_effective_at_check CHECK (effective_at >= 0)
);

CREATE TRIGGER discount_versions_reject_update BEFORE UPDATE ON discount_versions FOR EACH ROW EXECUTE FUNCTION pricing_reject_mutation();
CREATE TRIGGER discount_versions_reject_delete BEFORE DELETE ON discount_versions FOR EACH ROW EXECUTE FUNCTION pricing_reject_mutation();
CREATE TRIGGER discount_versions_reject_truncate BEFORE TRUNCATE ON discount_versions FOR EACH STATEMENT EXECUTE FUNCTION pricing_reject_mutation();
