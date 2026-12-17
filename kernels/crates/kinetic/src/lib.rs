//! Answers "what happens if we do this" and "may we" before anything is written.
//!
//! A scenario is a typed graph of quantities that push on each other over time. Every sample is run twice with the same
//! random numbers, without and with the action, so the difference is the effect of the action and nothing else. Draws
//! belong to a node, a step and a sample, so results depend only on the seed, never on thread count or graph layout.

mod guard;
mod kernel;
mod loops;
mod paths;
mod plan;
#[cfg(feature = "python")]
pub mod python;
mod random;
mod report;
mod scc;
mod scenario;

pub use guard::{Verdict, decide, evaluate, reads};
pub use random::{Draw, draw, normal, philox};
pub use report::{LimitReport, OutcomeReport, Path, Report, Spread, simulate};
pub use scenario::{Better, Change, Combine, Edge, Intervention, Limit, Mechanism, Node, Noise, Outcome, Scenario};

#[derive(Debug, thiserror::Error)]
pub enum KineticError {
    #[error("{0}")]
    Invalid(String),
    #[error("these quantities push on each other within one step, so one of the links needs a lag: {0}")]
    Cycle(String),
    #[error("the simulation of '{0}' grew beyond every bound")]
    Diverged(String),
    #[error("the expression does not read: {0}")]
    Expression(String),
    #[error("the expression cannot be evaluated: {0}")]
    Evaluation(String),
    #[error("this document does not read: {0}")]
    Json(#[from] serde_json::Error),
}
