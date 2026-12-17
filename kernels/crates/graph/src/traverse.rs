use std::collections::hash_map::Entry;

use rustc_hash::FxHashMap;

use crate::{EdgeFilter, EdgeIx, NodeIx, Snapshot};

#[derive(Debug, Default)]
pub struct Neighborhood {
    /// Nodes in breadth-first order with their hop distance.
    pub nodes: Vec<(NodeIx, u32)>,
    pub edges: Vec<EdgeIx>,
    /// The node limit cut the search short.
    pub truncated: bool,
}

pub fn k_hop(graph: &Snapshot, seeds: &[NodeIx], hops: u32, max_nodes: usize, filter: &EdgeFilter) -> Neighborhood {
    let mut found = Neighborhood::default();
    let mut depth = FxHashMap::default();
    for &seed in seeds {
        if found.nodes.len() == max_nodes && !depth.contains_key(&seed) {
            found.truncated = true;
        } else if depth.insert(seed, 0).is_none() {
            found.nodes.push((seed, 0));
        }
    }
    let mut head = 0;
    while let Some(&(node, level)) = found.nodes.get(head) {
        head += 1;
        if level == hops || (level > 0 && !graph.expandable(node, filter)) {
            continue;
        }
        for (next, edge) in graph.neighbors(node, filter) {
            if let Entry::Vacant(unseen) = depth.entry(next) {
                if found.nodes.len() == max_nodes {
                    found.truncated = true;
                    continue;
                }
                unseen.insert(level + 1);
                found.nodes.push((next, level + 1));
            }
            found.edges.push(edge);
        }
    }
    found.edges.sort_unstable();
    found.edges.dedup();
    found
}
