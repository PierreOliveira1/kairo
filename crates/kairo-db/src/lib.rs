//! Durable Kairo persistence: SQLite in WAL mode with a dedicated writer actor.

pub mod actor;
pub mod error;
pub mod migrations;

pub use actor::{
    ClaimedEvent, ConfigScheduleSync, CostReportRow, DbHandle, EmitResult, NewMemory, NewSchedule,
    NewStandaloneRun, SessionAttachment,
};
pub use error::DbError;
pub use migrations::{configure_pragmas, run_migrations};
