DO $check$
DECLARE
    dup_groups BIGINT;
BEGIN
    SELECT COUNT(*) INTO dup_groups
    FROM (
        SELECT channel, model, candidate_at
        FROM pending_confirmations
        WHERE candidate_at IS NOT NULL
        GROUP BY channel, model, candidate_at
        HAVING COUNT(*) > 1
    ) AS duplicates;
    IF dup_groups > 0 THEN
        RAISE EXCEPTION '存在 % 组重复的待确认候选记录，迁移 0009 中止，未改动任何数据；这张表只能插入，需由人工决定如何处理后再迁移', dup_groups;
    END IF;
END
$check$;

CREATE UNIQUE INDEX pending_confirmations_candidate_key
    ON pending_confirmations (channel, model, candidate_at)
    WHERE candidate_at IS NOT NULL;
