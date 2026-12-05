-- 部署前核对：本迁移添加 CHECK 约束时会校验 discount_versions 的存量行。
-- 首次部署 pricing-postgres 或对已有 discount_versions 的库执行 0006 之前，
-- 必须先执行以下查询并确认返回空：
--   SELECT id FROM discount_versions WHERE id = 'pricing:no-discount';
-- 处置方式：若已有该行，本迁移会失败；本迁移不会自动删除或改写存量行。
-- 请先停下，由运维确认该行来源后再处置。
ALTER TABLE discount_versions ADD CONSTRAINT discount_versions_id_reserved_check CHECK (id <> 'pricing:no-discount');
