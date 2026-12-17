//! One matching kernel for batch and online entity resolution: the same normalising, blocking, scoring and
//! clustering code answers both, so the two agree by construction.
//!
//! Output never depends on thread count or on the order of the input.

mod anchor;
mod block;
mod bulk;
mod cluster;
mod compare;
mod estimate;
mod identifier;
mod model;
mod normalize;
#[cfg(feature = "python")]
pub mod python;
mod score;

pub use block::{BlockingKey, Tallied};
pub use bulk::{Beyond, Crowd, Crowned, Loaded, Pair, Rows};
pub use cluster::{Ruling, Settled};
pub use identifier::{valid_iban, valid_lei, valid_tax_number};
pub use model::{
    BlockingRule, Bridges, Calibration, Common, Comparator, Feature, Frequencies, IdentityError, Level, MatchModel,
    Record, RecordKey,
};
pub use score::{Evidence, Likely, Match, Matcher};
