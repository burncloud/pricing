ALTER TABLE discount_versions ADD CONSTRAINT discount_versions_id_reserved_check CHECK (id <> 'pricing:no-discount');
