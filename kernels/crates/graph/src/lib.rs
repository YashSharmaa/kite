//! Immutable bi-temporal graph snapshots and the local algorithms that cut a small context out of them.
//!
//! Every query touches only the neighbourhood it needs: no algorithm here allocates per graph node.

mod context;
mod csr;
mod intern;
mod ppr;
mod steiner;
mod traverse;

pub use context::{ContextParams, Subgraph, context_subgraph};
pub use csr::{Direction, EdgeFilter, EdgeIx, GraphError, NodeIx, Snapshot};
pub use ppr::{Ppr, PprParams, personalized_pagerank};
pub use steiner::{CostModel, SteinerTree, steiner_tree};
pub use traverse::{Neighborhood, k_hop};
