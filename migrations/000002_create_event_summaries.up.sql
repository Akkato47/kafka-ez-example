CREATE TABLE IF NOT EXISTS event_summaries (
    id           BIGSERIAL PRIMARY KEY,
    user_id      VARCHAR(64) NOT NULL,
    event_type   VARCHAR(64) NOT NULL,
    count        BIGINT NOT NULL DEFAULT 0,
    last_event_at TIMESTAMP NOT NULL,
    UNIQUE (user_id, event_type)
);

CREATE INDEX IF NOT EXISTS idx_event_summaries_user_id ON event_summaries(user_id);
