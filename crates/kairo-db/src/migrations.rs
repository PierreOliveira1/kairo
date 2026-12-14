use kairo_core::now_epoch_ms;
use rusqlite::{params, Connection, Transaction, TransactionBehavior};
use std::time::{Duration, Instant};

use crate::error::DbError;

const BUSY_RETRY_TIMEOUT: Duration = Duration::from_millis(5000);
const BUSY_RETRY_DELAY: Duration = Duration::from_millis(20);

const MIGRATION_VERSION_V1: i64 = 1;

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
    triaged       INTEGER NOT NULL DEFAULT 0,
    claimed_by_run TEXT,
    steered_at     INTEGER,
    UNIQUE (agent_id, dedup_key)
);

CREATE INDEX IF NOT EXISTS idx_events_poll
    ON events (status, available_at, priority DESC);

CREATE INDEX IF NOT EXISTS idx_events_ready
    ON events (agent_id, status, triaged, available_at, priority DESC);

CREATE INDEX IF NOT EXISTS idx_events_claimed_run
    ON events (claimed_by_run);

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

CREATE TABLE IF NOT EXISTS agent_overrides (
    agent_id    TEXT PRIMARY KEY,
    mode        TEXT NOT NULL,
    updated_at  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS session_attachments (
    agent_id      TEXT PRIMARY KEY,
    session_pid   INTEGER,
    wake_cmd      TEXT,
    attached_at   INTEGER NOT NULL,
    last_seen_at  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS sources (
    id              TEXT PRIMARY KEY,
    cmd             TEXT NOT NULL,
    interval_secs   INTEGER NOT NULL,
    cursor          TEXT,
    last_checked_at INTEGER,
    next_check_at   INTEGER NOT NULL,
    enabled         INTEGER NOT NULL DEFAULT 1
);

CREATE INDEX IF NOT EXISTS idx_sources_due
    ON sources (enabled, next_check_at);
"#;

const MIGRATION_VERSION_V2: i64 = 2;

const SCHEMA_V2: &str = r#"
CREATE TABLE IF NOT EXISTS session_attachments (
    agent_id      TEXT PRIMARY KEY,
    session_pid   INTEGER,
    wake_cmd      TEXT,
    attached_at   INTEGER NOT NULL,
    last_seen_at  INTEGER NOT NULL
);
"#;

const MIGRATION_VERSION_V3: i64 = 3;

const SCHEMA_V3: &str = r#"
ALTER TABLE schedules ADD COLUMN spec_json TEXT;

CREATE TABLE IF NOT EXISTS threads (
    id          TEXT PRIMARY KEY,
    agent_id    TEXT NOT NULL,
    title       TEXT NOT NULL,
    status      TEXT NOT NULL,
    priority    TEXT NOT NULL,
    entity_id   TEXT,
    next_step   TEXT,
    notes       TEXT,
    created_at  INTEGER NOT NULL,
    updated_at  INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_threads_agent
    ON threads (agent_id, status, priority DESC, updated_at DESC);

CREATE TABLE IF NOT EXISTS watchers (
    id               TEXT PRIMARY KEY,
    agent_id         TEXT NOT NULL,
    cmd              TEXT NOT NULL,
    interval_secs    INTEGER NOT NULL,
    mode             TEXT NOT NULL,
    event_type       TEXT NOT NULL,
    entity_id        TEXT,
    reason           TEXT,
    active_hours     TEXT,
    emit_initial     INTEGER NOT NULL DEFAULT 0,
    last_hash        TEXT,
    last_excerpt     TEXT,
    last_checked_at  INTEGER,
    next_check_at    INTEGER NOT NULL,
    enabled          INTEGER NOT NULL DEFAULT 1
);

CREATE INDEX IF NOT EXISTS idx_watchers_due
    ON watchers (enabled, next_check_at);
"#;

const MIGRATION_VERSION_V4: i64 = 4;

const SCHEMA_V4: &str = r#"
CREATE TABLE IF NOT EXISTS sources (
    id              TEXT PRIMARY KEY,
    cmd             TEXT NOT NULL,
    interval_secs   INTEGER NOT NULL,
    cursor          TEXT,
    last_checked_at INTEGER,
    next_check_at   INTEGER NOT NULL,
    enabled         INTEGER NOT NULL DEFAULT 1
);

CREATE INDEX IF NOT EXISTS idx_sources_due
    ON sources (enabled, next_check_at);
"#;

const MIGRATION_VERSION_V5: i64 = 5;

pub fn configure_pragmas(conn: &Connection) -> Result<(), DbError> {
    conn.busy_timeout(Duration::from_millis(5000))?;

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

    tx.execute_batch(SCHEMA_V2)?;
    apply_migration(&tx, MIGRATION_VERSION_V2, SCHEMA_V2)?;

    apply_migration(&tx, MIGRATION_VERSION_V3, SCHEMA_V3)?;

    apply_migration(&tx, MIGRATION_VERSION_V4, SCHEMA_V4)?;

    apply_migration_v5(&tx)?;

    tx.commit()?;
    Ok(())
}

fn apply_migration_v5(tx: &Transaction<'_>) -> Result<(), DbError> {
    let already_applied: bool = tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = ?1)",
        params![MIGRATION_VERSION_V5],
        |row| row.get(0),
    )?;
    if already_applied {
        return Ok(());
    }

    let columns = table_columns(tx, "events")?;
    if !columns.iter().any(|column| column == "claimed_by_run") {
        tx.execute_batch("ALTER TABLE events ADD COLUMN claimed_by_run TEXT;")?;
    }
    if !columns.iter().any(|column| column == "steered_at") {
        tx.execute_batch("ALTER TABLE events ADD COLUMN steered_at INTEGER;")?;
    }
    tx.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_events_claimed_run ON events (claimed_by_run);",
    )?;
    tx.execute(
        "INSERT OR IGNORE INTO schema_migrations (version, applied_at) VALUES (?1, ?2)",
        params![MIGRATION_VERSION_V5, now_epoch_ms()],
    )?;
    Ok(())
}

fn table_columns(tx: &Transaction<'_>, table: &str) -> Result<Vec<String>, DbError> {
    let mut statement = tx.prepare(&format!("PRAGMA table_info({table})"))?;
    let rows = statement.query_map([], |row| row.get::<_, String>(1))?;
    let mut columns = Vec::new();
    for row in rows {
        columns.push(row?);
    }
    Ok(columns)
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

#[cfg(test)]
mod tests {
    use super::*;

    fn table_exists(conn: &Connection, name: &str) -> bool {
        conn.query_row(
            "SELECT EXISTS (
                SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1
             )",
            params![name],
            |row| row.get(0),
        )
        .expect("table lookup")
    }

    #[test]
    fn v3_preserves_v2_schedules_and_adds_threads_and_watchers() {
        let conn = Connection::open_in_memory().expect("memory database");
        conn.execute_batch(SCHEMA_V1).expect("v1 schema");
        conn.execute(
            "INSERT INTO schedules (
                id, agent_id, entity_id, cron_expr, next_run_at, event_type,
                payload_json, wakeup_depth, enabled, created_by_run
             ) VALUES (?1, ?2, NULL, ?3, ?4, ?5, ?6, 1, 1, NULL)",
            params!["sch_old", "agent-a", "*/5 * * * *", 1_000, "timer", "{}"],
        )
        .expect("legacy schedule");
        conn.execute_batch(SCHEMA_V2).expect("v2 schema");

        run_migrations(&conn).expect("migrate legacy database");
        run_migrations(&conn).expect("migrations are idempotent");

        let (cron_expr, spec_json, next_run_at): (String, Option<String>, i64) = conn
            .query_row(
                "SELECT cron_expr, spec_json, next_run_at FROM schedules WHERE id = 'sch_old'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .expect("legacy schedule survives");
        assert_eq!(cron_expr, "*/5 * * * *");
        assert_eq!(spec_json, None);
        assert_eq!(next_run_at, 1_000);

        assert!(table_exists(&conn, "threads"));
        assert!(table_exists(&conn, "watchers"));
        assert!(table_exists(&conn, "sources"));
        let version: i64 = conn
            .query_row("SELECT MAX(version) FROM schema_migrations", [], |row| {
                row.get(0)
            })
            .expect("latest migration");
        assert_eq!(version, MIGRATION_VERSION_V5);
    }

    fn column_exists(conn: &Connection, table: &str, column: &str) -> bool {
        let mut statement = conn
            .prepare(&format!("PRAGMA table_info({table})"))
            .expect("table info");
        let rows = statement
            .query_map([], |row| row.get::<_, String>(1))
            .expect("table columns");
        for row in rows {
            if row.expect("column") == column {
                return true;
            }
        }
        false
    }

    #[test]
    fn v5_preserves_v4_events_and_adds_claim_and_steer_columns() {
        let conn = Connection::open_in_memory().expect("memory database");
        conn.execute_batch(SCHEMA_V1).expect("v1 schema");
        conn.execute_batch(SCHEMA_V2).expect("v2 schema");
        conn.execute_batch(SCHEMA_V3).expect("v3 schema");
        conn.execute_batch(SCHEMA_V4).expect("v4 schema");
        conn.execute_batch(
            "DROP INDEX idx_events_claimed_run;
             ALTER TABLE events DROP COLUMN claimed_by_run;
             ALTER TABLE events DROP COLUMN steered_at;
             CREATE TABLE schema_migrations (
                 version     INTEGER PRIMARY KEY,
                 applied_at  INTEGER NOT NULL
             );
             INSERT INTO schema_migrations (version, applied_at)
             VALUES (1, 1), (2, 2), (3, 3), (4, 4);",
        )
        .expect("legacy migrations");
        conn.execute(
            "INSERT INTO events (
                id, agent_id, event_type, payload_json, status, available_at, created_at, triaged
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 1)",
            params!["evt_old", "agent-a", "message", "{}", "pending", 1_000, 1_000],
        )
        .expect("legacy event");

        run_migrations(&conn).expect("migrate legacy database");
        run_migrations(&conn).expect("migrations are idempotent");

        assert!(column_exists(&conn, "events", "claimed_by_run"));
        assert!(column_exists(&conn, "events", "steered_at"));
        let event: String = conn
            .query_row(
                "SELECT agent_id FROM events WHERE id = 'evt_old'",
                [],
                |row| row.get(0),
            )
            .expect("event survives");
        assert_eq!(event, "agent-a");
        let index: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master
                 WHERE type = 'index' AND name = 'idx_events_claimed_run'",
                [],
                |row| row.get(0),
            )
            .expect("claimed run index");
        assert_eq!(index, 1);
        let version: i64 = conn
            .query_row("SELECT MAX(version) FROM schema_migrations", [], |row| {
                row.get(0)
            })
            .expect("latest migration");
        assert_eq!(version, MIGRATION_VERSION_V5);
    }

    #[test]
    fn v4_preserves_v3_data_and_adds_sources() {
        let conn = Connection::open_in_memory().expect("memory database");
        conn.execute_batch(SCHEMA_V1).expect("v1 schema");
        conn.execute_batch(SCHEMA_V2).expect("v2 schema");
        conn.execute_batch(SCHEMA_V3).expect("v3 schema");
        conn.execute_batch(
            "DROP TABLE sources;
             CREATE TABLE schema_migrations (
                 version     INTEGER PRIMARY KEY,
                 applied_at  INTEGER NOT NULL
             );
             INSERT INTO schema_migrations (version, applied_at)
             VALUES (1, 1), (2, 2), (3, 3);",
        )
        .expect("legacy migrations");
        conn.execute(
            "INSERT INTO schedules (
                id, agent_id, entity_id, cron_expr, spec_json, next_run_at, event_type,
                payload_json, wakeup_depth, enabled, created_by_run
             ) VALUES (?1, ?2, NULL, ?3, NULL, ?4, ?5, ?6, 0, 1, NULL)",
            params!["sch_old", "agent-a", "*/5 * * * *", 1_000, "timer", "{}"],
        )
        .expect("legacy schedule");
        conn.execute(
            "INSERT INTO watchers (
                id, agent_id, cmd, interval_secs, mode, event_type, entity_id, reason,
                active_hours, emit_initial, last_hash, last_excerpt, last_checked_at,
                next_check_at, enabled
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, NULL, NULL, NULL, 0, NULL, NULL, NULL, ?7, 1)",
            params![
                "wat_old",
                "agent-a",
                "check",
                60,
                "on_change",
                "watcher_triggered",
                1_000
            ],
        )
        .expect("legacy watcher");

        run_migrations(&conn).expect("migrate legacy database");
        run_migrations(&conn).expect("migrations are idempotent");

        assert!(table_exists(&conn, "sources"));
        let schedule: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM schedules WHERE id = 'sch_old'",
                [],
                |row| row.get(0),
            )
            .expect("schedule survives");
        assert_eq!(schedule, 1);
        let watcher: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM watchers WHERE id = 'wat_old'",
                [],
                |row| row.get(0),
            )
            .expect("watcher survives");
        assert_eq!(watcher, 1);
        let version: i64 = conn
            .query_row("SELECT MAX(version) FROM schema_migrations", [], |row| {
                row.get(0)
            })
            .expect("latest migration");
        assert_eq!(version, MIGRATION_VERSION_V5);
    }
}
