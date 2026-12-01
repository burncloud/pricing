CREATE FUNCTION pricing_reject_mutation() RETURNS trigger LANGUAGE plpgsql AS $fn$
BEGIN
    RAISE EXCEPTION '% rejects %', TG_TABLE_NAME, TG_OP USING ERRCODE = 'P0001';
END;
$fn$;

CREATE TABLE official_price_versions (
    id TEXT NOT NULL,
    platform TEXT NOT NULL,
    model TEXT NOT NULL,
    input_currency TEXT NOT NULL,
    input_minor BIGINT NOT NULL,
    cached_input_currency TEXT NOT NULL,
    cached_input_minor BIGINT NOT NULL,
    output_currency TEXT NOT NULL,
    output_minor BIGINT NOT NULL,
    effective_at BIGINT NOT NULL,
    origin TEXT NOT NULL,
    CONSTRAINT official_price_versions_pkey PRIMARY KEY (id),
    CONSTRAINT official_price_versions_effective_key UNIQUE (platform, model, effective_at),
    CONSTRAINT official_price_versions_id_check CHECK (id <> ''),
    CONSTRAINT official_price_versions_platform_check CHECK (platform <> ''),
    CONSTRAINT official_price_versions_model_check CHECK (model <> ''),
    CONSTRAINT official_price_versions_origin_check CHECK (origin <> ''),
    CONSTRAINT official_price_versions_input_currency_check CHECK (input_currency IN ('USD', 'CNY')),
    CONSTRAINT official_price_versions_cached_currency_check CHECK (cached_input_currency IN ('USD', 'CNY')),
    CONSTRAINT official_price_versions_output_currency_check CHECK (output_currency IN ('USD', 'CNY')),
    CONSTRAINT official_price_versions_currency_same_check CHECK (input_currency = cached_input_currency AND cached_input_currency = output_currency),
    CONSTRAINT official_price_versions_input_minor_check CHECK (input_minor >= 0),
    CONSTRAINT official_price_versions_cached_minor_check CHECK (cached_input_minor >= 0),
    CONSTRAINT official_price_versions_output_minor_check CHECK (output_minor >= 0),
    CONSTRAINT official_price_versions_effective_at_check CHECK (effective_at >= 0)
);

CREATE TRIGGER official_price_versions_reject_update BEFORE UPDATE ON official_price_versions FOR EACH ROW EXECUTE FUNCTION pricing_reject_mutation();
CREATE TRIGGER official_price_versions_reject_delete BEFORE DELETE ON official_price_versions FOR EACH ROW EXECUTE FUNCTION pricing_reject_mutation();
CREATE TRIGGER official_price_versions_reject_truncate BEFORE TRUNCATE ON official_price_versions FOR EACH STATEMENT EXECUTE FUNCTION pricing_reject_mutation();
