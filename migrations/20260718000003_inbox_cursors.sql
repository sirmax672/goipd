CREATE TABLE inbox_cursors (
    cursor INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE REFERENCES events(id) ON DELETE CASCADE
);

INSERT INTO inbox_cursors(event_id)
SELECT id FROM events WHERE event_type = 'gateway.receive' ORDER BY rowid;

CREATE TRIGGER index_incoming_sms
AFTER INSERT ON events WHEN NEW.event_type = 'gateway.receive'
BEGIN
    INSERT INTO inbox_cursors(event_id) VALUES (NEW.id);
END;
