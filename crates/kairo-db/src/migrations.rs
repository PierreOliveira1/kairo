//! Kairo SQLite PRAGMAs and migrations.

use kairo_core::now_epoch_ms;
use rusqlite::{params, Connection, Transaction, TransactionBehavior};
use std::time::{Duration, Instant};

use crate::error::DbError;

const BUSY_RETRY_TIMEOUT: Duration = Duration::from_millis(5000);
const BUSY_RETRY_DELAY: Duration = Duration::from_millis(20);

const MIGRATION_VERSION_V1: i64 = 1;
const MIGRATION_VERSION_V2: i64 = 2;
const MIGRATION_VERSION_V3: i64 = 3;

const SCHEMA_V1: &str = r#"
CREATE TABLE IF NOT EXISTS events (
    id            TEXT PRIMARY KEY,
    agent_id      TEXT NOT NULL,
    event_type    TEXT NOT NULL,
    entity_id     TEXT,
    dedup_key     TEXT,
    payload_json  TEXT NOT NULL,
    priority      INTEGER NOT NULL DEFAULT 0,
    status        TEXT NOT NULL,
    wakeup_depth  INTEGER NOT NULL DEFAULT 0,
    available_at  INTEGER NOT NULL,
    created_at    INTEGER NOT NULL,
    UNIQUE (agent_id, dedup_key)
);

CREATE INDEX IF NOT EXISTS idx_events_poll
    ON events (status, available_at, priority DESC);

CREATE TABLE IF NOT EXISTS entity_locks (
    lock_key       TEXT PRIMARY KEY,
    holder_run_id  TEXT NOT NULL,
    leased_until   INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS runs (
    id             TEXT PRIMARY KEY,
    agent_id       TEXT NOT NULL,
    event_id       TEXT REFERENCES events (id),
    entity_id      TEXT,
    runner_name    TEXT NOT NULL,
    stage          TEXT NOT NULL,
    status         TEXT NOT NULL,
    tokens_in      INTEGER NOT NULL DEFAULT 0,
    tokens_cached  INTEGER NOT NULL DEFAULT 0,
    tokens_out     INTEGER NOT NULL DEFAULT 0,
    cost_usd       REAL NOT NULL DEFAULT 0,
    summary        TEXT,
    error_text     TEXT,
    started_at     INTEGER NOT NULL,
    finished_at    INTEGER
);

CREATE INDEX IF NOT EXISTS idx_runs_budget
    ON runs (agent_id, started_at);

CREATE TABLE IF NOT EXISTS memories (
    id             TEXT PRIMARY KEY,
    agent_id       TEXT NOT NULL,
    entity_id      TEXT,
    kind           TEXT NOT NULL,
    content        TEXT NOT NULL,
    confidence     REAL NOT NULL DEFAULT 1.0,
    source_run_id  TEXT REFERENCES runs (id),
    expires_at     INTEGER,
    archived       INTEGER NOT NULL DEFAULT 0,
    created_at     INTEGER NOT NULL,
    updated_at     INTEGER NOT NULL
);

CREATE VIRTUAL TABLE IF NOT EXISTS memories_fts USING fts5(
    content,
    entity_id,
    kind,
    content='memories',
    content_rowid='rowid',
    tokenize='porter unicode61'
);

CREATE TRIGGER IF NOT EXISTS memories_ai AFTER INSERT ON memories BEGIN
    INSERT INTO memories_fts (rowid, content, entity_id, kind)
    VALUES (new.rowid, new.content, new.entity_id, new.kind);
END;

CREATE TRIGGER IF NOT EXISTS memories_ad AFTER DELETE ON memories BEGIN
    INSERT INTO memories_fts (memories_fts, rowid, content, entity_id, kind)
    VALUES ('delete', old.rowid, old.content, old.entity_id, old.kind);
END;

CREATE TRIGGER IF NOT EXISTS memories_au AFTER UPDATE ON memories BEGIN
    INSERT INTO memories_fts (memories_fts, rowid, content, entity_id, kind)
    VALUES ('delete', old.rowid, old.content, old.entity_id, old.kind);
    INSERT INTO memories_fts (rowid, content, entity_id, kind)
    VALUES (new.rowid, new.content, new.entity_id, new.kind);
END;

CREATE TABLE IF NOT EXISTS schedules (
    id              TEXT PRIMARY KEY,
    agent_id        TEXT NOT NULL,
    entity_id       TEXT,
    cron_expr       TEXT,
    next_run_at     INTEGER NOT NULL,
    event_type      TEXT NOT NULL,
    payload_json    TEXT NOT NULL,
    wakeup_depth    INTEGER NOT NULL DEFAULT 0,
    enabled         INTEGER NOT NULL DEFAULT 1,
    created_by_run  TEXT REFERENCES runs (id)
);

CREATE INDEX IF NOT EXISTS idx_schedules_due
    ON schedules (enabled, next_run_at);

CREATE TABLE IF NOT EXISTS approvals (
    id            TEXT PRIMARY KEY,
    agent_id      TEXT NOT NULL,
    run_id        TEXT REFERENCES runs (id),
    tool_name     TEXT NOT NULL,
    argv_json     TEXT NOT NULL,
    payload_hash  TEXT NOT NULL,
    summary       TEXT NOT NULL,
    risk_level    TEXT NOT NULL,
    status        TEXT NOT NULL,
    result_json   TEXT,
    expires_at    INTEGER,
    created_at    INTEGER NOT NULL,
    decided_at    INTEGER
);

CREATE TABLE IF NOT EXISTS tool_audit (
    id           TEXT PRIMARY KEY,
    agent_id     TEXT NOT NULL,
    run_id       TEXT,
    tool_name    TEXT NOT NULL,
    argv_json    TEXT NOT NULL,
    decision     TEXT NOT NULL,
    exit_code    INTEGER,
    duration_ms  INTEGER NOT NULL DEFAULT 0,
    created_at   INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_tool_audit_rate
    ON tool_audit (agent_id, tool_name, created_at);

CREATE TABLE IF NOT EXISTS agent_overrides (
    agent_id    TEXT PRIMARY KEY,
    mode        TEXT NOT NULL,
    updated_at  INTEGER NOT NULL
);
"#;

const SCHEMA_V2: &str = r#"
ALTER TABLE tool_audit ADD COLUMN rule_cmd TEXT;

CREATE INDEX IF NOT EXISTS idx_tool_audit_rule_rate
    ON tool_audit (agent_id, tool_name, rule_cmd, created_at);
"#;

const SCHEMA_V3: &str = r#"
ALTER TABLE events ADD COLUMN triaged INTEGER NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS idx_events_ready
    ON events (agent_id, status, triaged, available_at, priority DESC);
"#;

pub fn configure_pragmas(conn: &Connection) -> Result<(), DbError> {
    // busy_timeout must be active before any lock attempt (WAL, concurrent
    // migrations, and claims).
    conn.busy_timeout(Duration::from_millis(5000))?;

    // `PRAGMA journal_mode = WAL` can return SQLITE_BUSY without consulting the
    // busy handler while another connection is switching journal mode, so we
    // retry until the deadline before giving up.
    enable_wal(conn)?;

    conn.execute_batch(
        "PRAGMA synchronous = NORMAL;
         PRAGMA foreign_keys = ON;
         PRAGMA temp_store = MEMORY;",
    )?;
    Ok(())
}

fn enable_wal(conn: &Connection) -> Result<(), DbError> {
    let deadline = Instant::now() + BUSY_RETRY_TIMEOUT;

    loop {
        let result: Result<String, rusqlite::Error> =
            conn.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0));

        match result {
            Ok(_) => return Ok(()),
            Err(error) if is_busy(&error) && Instant::now() < deadline => {
                std::thread::sleep(BUSY_RETRY_DELAY);
            }
            Err(error) => return Err(error.into()),
        }
    }
}

fn is_busy(error: &rusqlite::Error) -> bool {
    matches!(
        error,
        rusqlite::Error::SqliteFailure(inner, _)
            if inner.code == rusqlite::ErrorCode::DatabaseBusy
                || inner.code == rusqlite::ErrorCode::DatabaseLocked
    )
}

pub fn run_migrations(conn: &Connection) -> Result<(), DbError> {
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;

    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS schema_migrations (
            version     INTEGER PRIMARY KEY,
            applied_at  INTEGER NOT NULL
        );",
    )?;

    apply_migration(&tx, MIGRATION_VERSION_V1, SCHEMA_V1)?;
    apply_migration(&tx, MIGRATION_VERSION_V2, SCHEMA_V2)?;
    apply_migration(&tx, MIGRATION_VERSION_V3, SCHEMA_V3)?;

    tx.commit()?;
    Ok(())
}

fn apply_migration(tx: &Transaction<'_>, version: i64, schema: &str) -> Result<(), DbError> {
    let already_applied: bool = tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = ?1)",
        params![version],
        |row| row.get(0),
    )?;

    if !already_applied {
        tx.execute_batch(schema)?;
        tx.execute(
            "INSERT OR IGNORE INTO schema_migrations (version, applied_at) VALUES (?1, ?2)",
            params![version, now_epoch_ms()],
        )?;
    }

    Ok(())
}
