ALTER TABLE events ADD COLUMN receipt_key TEXT;
CREATE UNIQUE INDEX events_receipt_key ON events(receipt_key);
