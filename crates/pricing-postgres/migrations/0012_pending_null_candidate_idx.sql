CREATE INDEX pending_confirmations_null_candidate_idx
    ON pending_confirmations (channel, model, reasons, id COLLATE "C")
    WHERE candidate_at IS NULL;
