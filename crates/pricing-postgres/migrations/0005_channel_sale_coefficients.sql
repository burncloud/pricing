CREATE TABLE channel_sale_coefficient_versions (
    id TEXT NOT NULL,
    channel TEXT NOT NULL,
    numerator BIGINT NOT NULL,
    denominator BIGINT NOT NULL,
    effective_at BIGINT NOT NULL,
    origin TEXT NOT NULL,
    CONSTRAINT channel_sale_coefficient_versions_pkey PRIMARY KEY (id),
    CONSTRAINT channel_sale_coefficient_versions_effective_key UNIQUE (channel, effective_at),
    CONSTRAINT channel_sale_coefficient_versions_id_check CHECK (id <> ''),
    CONSTRAINT channel_sale_coefficient_versions_channel_check CHECK (channel <> ''),
    CONSTRAINT channel_sale_coefficient_versions_origin_check CHECK (origin <> ''),
    CONSTRAINT channel_sale_coefficient_versions_numerator_check CHECK (numerator >= 0),
    CONSTRAINT channel_sale_coefficient_versions_denominator_check CHECK (denominator > 0),
    CONSTRAINT channel_sale_coefficient_versions_effective_at_check CHECK (effective_at >= 0)
);

CREATE TRIGGER channel_sale_coefficient_versions_reject_update BEFORE UPDATE ON channel_sale_coefficient_versions FOR EACH ROW EXECUTE FUNCTION pricing_reject_mutation();
CREATE TRIGGER channel_sale_coefficient_versions_reject_delete BEFORE DELETE ON channel_sale_coefficient_versions FOR EACH ROW EXECUTE FUNCTION pricing_reject_mutation();
CREATE TRIGGER channel_sale_coefficient_versions_reject_truncate BEFORE TRUNCATE ON channel_sale_coefficient_versions FOR EACH STATEMENT EXECUTE FUNCTION pricing_reject_mutation();
