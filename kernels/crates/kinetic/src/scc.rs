/// Strongly connected components (Tarjan, without recursion). `out` lists the successors of each node.
pub(crate) fn components(out: &[Vec<usize>]) -> Vec<Vec<usize>> {
    const NEW: usize = usize::MAX;
    let (mut index, mut low, mut open) = (vec![NEW; out.len()], vec![0; out.len()], vec![false; out.len()]);
    let (mut stack, mut found, mut next) = (Vec::new(), Vec::new(), 0);
    for root in 0..out.len() {
        let mut calls = if index[root] == NEW { vec![(root, 0)] } else { Vec::new() };
        'calls: while let Some((node, seen)) = calls.pop() {
            if seen == 0 {
                (index[node], low[node], open[node]) = (next, next, true);
                next += 1;
                stack.push(node);
            } else {
                low[node] = low[node].min(low[out[node][seen - 1]]);
            }
            for (at, &to) in out[node].iter().enumerate().skip(seen) {
                if index[to] == NEW {
                    calls.extend([(node, at + 1), (to, 0)]);
                    continue 'calls;
                }
                if open[to] {
                    low[node] = low[node].min(index[to]);
                }
            }
            if low[node] == index[node] {
                let from = stack.iter().rposition(|&other| other == node).expect("the node is on the stack");
                let members = stack.split_off(from);
                for &member in &members {
                    open[member] = false;
                }
                found.push(members);
            }
        }
    }
    found
}
