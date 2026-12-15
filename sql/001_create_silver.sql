CREATE SCHEMA IF NOT EXISTS silver;

CREATE TABLE IF NOT EXISTS silver.plays (
    played_at       timestamptz NOT NULL,
    track_id        text NOT NULL,
    track_name      text NOT NULL,
    album_id        text,
    album_name      text,
    duration_ms     integer CHECK (duration_ms IS NULL OR duration_ms >= 0),
    artist_ids      jsonb NOT NULL DEFAULT '[]'::jsonb
                    CHECK (jsonb_typeof(artist_ids) = 'array'),
    artist_names    jsonb NOT NULL DEFAULT '[]'::jsonb
                    CHECK (jsonb_typeof(artist_names) = 'array'),
    context_type    text,
    context_uri     text,
    source_run_id   uuid NOT NULL,
    ingested_at     timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT plays_pkey PRIMARY KEY (played_at, track_id)
);

CREATE INDEX IF NOT EXISTS plays_played_at_idx ON silver.plays (played_at);
CREATE INDEX IF NOT EXISTS plays_track_id_idx ON silver.plays (track_id);

CREATE TABLE IF NOT EXISTS silver.ingestion_audit (
    run_id          uuid PRIMARY KEY,
    watermark       timestamptz NOT NULL,
    source_count    integer NOT NULL CHECK (source_count >= 0),
    valid_count     integer NOT NULL CHECK (valid_count >= 0),
    rejected_count  integer NOT NULL CHECK (rejected_count >= 0),
    inserted_count  integer NOT NULL CHECK (inserted_count >= 0),
    status          text NOT NULL CHECK (status IN ('loaded', 'succeeded', 'failed')),
    started_at      timestamptz NOT NULL,
    finished_at     timestamptz,
    failure_type    text
);
