CREATE TABLE pricing_feed_history (
    channel text NOT NULL REFERENCES channel_registry(id),
    stream text NOT NULL CHECK (stream IN ('catalog','discount')),
    scope_model text NOT NULL,
    revision bigint NOT NULL CHECK (revision > 0),
    source text NOT NULL,
    account_sha256 bytea NOT NULL CHECK (octet_length(account_sha256)=32),
    document_sha256 bytea NOT NULL CHECK (octet_length(document_sha256)=32),
    issued_ms bigint NOT NULL,
    received_ms bigint NOT NULL CHECK (received_ms >= issued_ms),
    operator_role name NOT NULL DEFAULT session_user,
    changed bigint NOT NULL CHECK (changed >= 0),
    PRIMARY KEY (channel,stream,scope_model,revision)
);
CREATE TRIGGER retain_feed_history BEFORE UPDATE OR DELETE OR TRUNCATE ON pricing_feed_history
    FOR EACH STATEMENT EXECUTE FUNCTION pricing_reject_mutation();
