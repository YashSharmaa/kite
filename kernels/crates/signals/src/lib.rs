//! Folds event streams into signals on an event-time grid.
//!
//! Every entity is evaluated at each multiple of `every`, over the events known by then. Events are a set ordered by
//! time and id, lateness follows the watermark of the partition that carried them, and an evaluation is done once every
//! partition has passed it. So the result never depends on how the stream is cut into steps, on which partition comes
//! first, on duplicates or on thread count.

mod detect;
mod engine;
mod entities;
pub mod forecast;
mod program;
#[cfg(feature = "python")]
pub mod python;
mod spread;
mod table;
pub mod trace;

pub use detect::{Shift, p_value, robust_slope};
pub use engine::{Engine, Moved};
pub use entities::Entities;
pub use program::Program;
pub use spread::{Spread, spread};

#[derive(Debug, thiserror::Error)]
pub enum SignalError {
    #[error("column '{0}' is missing")]
    MissingColumn(String),
    #[error("column '{0}' contains nulls")]
    Null(String),
    #[error("edge weights must lie between 0 and 1")]
    Weight,
    #[error("{0}")]
    Invalid(&'static str),
    #[error("this program does not read: {0}")]
    Program(#[from] serde_json::Error),
    #[error("this state does not read: {0}")]
    State(#[from] postcard::Error),
    #[error("the kernel gave up: {0}")]
    Panic(String),
    #[error(transparent)]
    Arrow(#[from] arrow_schema::ArrowError),
}
