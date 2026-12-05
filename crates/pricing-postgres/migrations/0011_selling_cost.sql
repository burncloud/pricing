ALTER TABLE selling_price_versions
    ADD COLUMN cost_currency TEXT,
    ADD COLUMN cost_input_minor BIGINT,
    ADD COLUMN cost_cached_input_minor BIGINT,
    ADD COLUMN cost_output_minor BIGINT;

ALTER TABLE selling_price_versions DISABLE TRIGGER selling_price_versions_reject_update;

UPDATE selling_price_versions AS s SET
    cost_currency = o.input_currency,
    cost_input_minor = div(o.input_minor::numeric * r.numerator + r.denominator - 1, r.denominator)::bigint,
    cost_cached_input_minor = div(o.cached_input_minor::numeric * r.numerator + r.denominator - 1, r.denominator)::bigint,
    cost_output_minor = div(o.output_minor::numeric * r.numerator + r.denominator - 1, r.denominator)::bigint
FROM official_price_versions AS o,
    (SELECT id, numerator, denominator FROM discount_versions UNION ALL SELECT 'pricing:no-discount', 1, 1) AS r
WHERE o.id = s.official AND r.id = s.discount;

ALTER TABLE selling_price_versions ENABLE TRIGGER selling_price_versions_reject_update;

ALTER TABLE selling_price_versions
    ALTER COLUMN cost_currency SET NOT NULL,
    ALTER COLUMN cost_input_minor SET NOT NULL,
    ALTER COLUMN cost_cached_input_minor SET NOT NULL,
    ALTER COLUMN cost_output_minor SET NOT NULL,
    ADD CONSTRAINT selling_price_versions_cost_currency_check CHECK (cost_currency IN ('USD', 'CNY')),
    ADD CONSTRAINT selling_price_versions_cost_minor_check CHECK (cost_input_minor >= 0 AND cost_cached_input_minor >= 0 AND cost_output_minor >= 0);

ALTER TABLE selling_candidate_versions
    ADD COLUMN cost_currency TEXT,
    ADD COLUMN cost_input_minor BIGINT,
    ADD COLUMN cost_cached_input_minor BIGINT,
    ADD COLUMN cost_output_minor BIGINT;

ALTER TABLE selling_candidate_versions DISABLE TRIGGER selling_candidate_versions_reject_update;

UPDATE selling_candidate_versions AS s SET
    cost_currency = o.input_currency,
    cost_input_minor = div(o.input_minor::numeric * r.numerator + r.denominator - 1, r.denominator)::bigint,
    cost_cached_input_minor = div(o.cached_input_minor::numeric * r.numerator + r.denominator - 1, r.denominator)::bigint,
    cost_output_minor = div(o.output_minor::numeric * r.numerator + r.denominator - 1, r.denominator)::bigint
FROM official_price_versions AS o,
    (SELECT id, numerator, denominator FROM discount_versions UNION ALL SELECT 'pricing:no-discount', 1, 1) AS r
WHERE o.id = s.official AND r.id = s.discount;

ALTER TABLE selling_candidate_versions ENABLE TRIGGER selling_candidate_versions_reject_update;

ALTER TABLE selling_candidate_versions
    ALTER COLUMN cost_currency SET NOT NULL,
    ALTER COLUMN cost_input_minor SET NOT NULL,
    ALTER COLUMN cost_cached_input_minor SET NOT NULL,
    ALTER COLUMN cost_output_minor SET NOT NULL,
    ADD CONSTRAINT selling_candidate_versions_cost_currency_check CHECK (cost_currency IN ('USD', 'CNY')),
    ADD CONSTRAINT selling_candidate_versions_cost_minor_check CHECK (cost_input_minor >= 0 AND cost_cached_input_minor >= 0 AND cost_output_minor >= 0);
