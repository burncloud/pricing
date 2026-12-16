ALTER TABLE pricing_feed_history ADD COLUMN direct_catalog boolean NOT NULL DEFAULT false;
-- Previous direct feeds stored only a digest. Never infer a signed binding
-- from mutable catalog rows. Seal these channels until the source is verified.
CREATE TABLE pricing_feed_legacy_direct (
    channel text PRIMARY KEY,
    revision bigint NOT NULL CHECK (revision>0),
    rebound boolean NOT NULL DEFAULT false
);
LOCK TABLE catalog IN SHARE ROW EXCLUSIVE MODE;
INSERT INTO pricing_feed_legacy_direct(channel, revision)
SELECT h.channel, max(h.revision) FROM pricing_feed_history h
WHERE h.stream='catalog' AND NOT EXISTS
    (SELECT FROM catalog_feed_channels f WHERE f.channel=h.channel)
GROUP BY h.channel;
INSERT INTO catalog_feed_channels(channel, revision)
SELECT channel,revision FROM pricing_feed_legacy_direct;
