ALTER TABLE pricing_feed_history DROP CONSTRAINT pricing_feed_history_stream_check;
ALTER TABLE pricing_feed_history ADD CHECK (stream IN ('catalog','discount','openai','review'));

CREATE TABLE pricing_feed_proposals (
    id text PRIMARY KEY,
    channel text NOT NULL,
    model text NOT NULL,
    revision bigint NOT NULL,
    created_ms bigint NOT NULL,
    expires_ms bigint NOT NULL CHECK (expires_ms > created_ms),
    official text NOT NULL REFERENCES official_price_versions(id),
    discount text NOT NULL REFERENCES discount_versions(id),
    policy text NOT NULL CHECK (policy='T-0045'),
    costs bigint[] NOT NULL CHECK (cardinality(costs)=3),
    prices bigint[] NOT NULL CHECK (cardinality(prices)=3),
    review_needed boolean NOT NULL,
    UNIQUE(channel, model, revision)
);
CREATE TABLE pricing_feed_decisions (
    proposal text PRIMARY KEY REFERENCES pricing_feed_proposals(id),
    actor text NOT NULL CHECK (actor <> ''),
    approved boolean NOT NULL,
    decided_ms bigint NOT NULL,
    proof bytea NOT NULL CHECK (octet_length(proof)=32)
);
CREATE TRIGGER retain_proposals BEFORE UPDATE OR DELETE OR TRUNCATE ON pricing_feed_proposals
    FOR EACH STATEMENT EXECUTE FUNCTION pricing_reject_mutation();
CREATE TRIGGER retain_decisions BEFORE UPDATE OR DELETE OR TRUNCATE ON pricing_feed_decisions
    FOR EACH STATEMENT EXECUTE FUNCTION pricing_reject_mutation();

-- Once enrolled, the legacy full-price scheduler must not reset an approved sale.
CREATE FUNCTION pricing_feed_guard() RETURNS trigger LANGUAGE plpgsql AS $fn$
BEGIN
    IF EXISTS (SELECT FROM pricing_feed_proposals WHERE channel=NEW.channel AND model=NEW.model)
       AND NOT EXISTS (
        SELECT FROM pricing_feed_decisions d JOIN pricing_feed_proposals p ON d.proposal=p.id
        WHERE d.approved AND d.decided_ms=NEW.effective_at AND p.id=NEW.id
          AND p.channel=NEW.channel AND p.model=NEW.model
          AND (p.official,p.discount)=(NEW.official,NEW.discount)
          AND NEW.input_currency='USD' AND NEW.cost_currency='USD'
          AND p.prices=ARRAY[NEW.input_minor,NEW.cached_input_minor,NEW.output_minor]
          AND p.costs=ARRAY[NEW.cost_input_minor,NEW.cost_cached_input_minor,NEW.cost_output_minor])
    THEN RAISE EXCEPTION 'managed sale requires signed policy decision';
    END IF;
    RETURN NEW;
END;
$fn$;
CREATE TRIGGER verify_feed_publication BEFORE INSERT ON selling_price_versions
    FOR EACH ROW EXECUTE FUNCTION pricing_feed_guard();
