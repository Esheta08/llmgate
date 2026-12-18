-- Phase 6: model "auto" starts on a cheap model and steps up when its answer is empty.
-- On such rows, cost and tokens include the discarded first answer.
ALTER TABLE request_log ADD COLUMN escalated_from TEXT;
