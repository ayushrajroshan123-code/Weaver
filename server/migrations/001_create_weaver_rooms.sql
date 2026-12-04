CREATE TABLE IF NOT EXISTS weaver_rooms (
    room_id TEXT PRIMARY KEY,
    schema_version INTEGER NOT NULL
        DEFAULT 1 CHECK (schema_version = 1),
    revision BIGINT NOT NULL
        DEFAULT 1 CHECK (revision >= 1),
    snapshot BYTEA NOT NULL,
    node_count INTEGER NOT NULL
        CHECK (node_count >= 0),
    snapshot_bytes INTEGER NOT NULL
        CHECK (snapshot_bytes >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (snapshot_bytes = octet_length(snapshot))
);

CREATE INDEX IF NOT EXISTS idx_weaver_rooms_updated_at
    ON weaver_rooms (updated_at DESC);
