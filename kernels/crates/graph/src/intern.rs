use std::hash::BuildHasher;

use hashbrown::{DefaultHashBuilder, HashTable};

/// Dense ids for strings, in order of first appearance. Each string is stored once.
#[derive(Debug, Default)]
pub(crate) struct Interner {
    text: String,
    ends: Vec<usize>,
    table: HashTable<u32>,
    hasher: DefaultHashBuilder,
}

impl Interner {
    pub fn len(&self) -> usize {
        self.ends.len()
    }

    pub fn resolve(&self, ix: u32) -> &str {
        slice(&self.text, &self.ends, ix)
    }

    pub fn get(&self, key: &str) -> Option<u32> {
        let hash = self.hasher.hash_one(key);
        self.table.find(hash, |&ix| self.resolve(ix) == key).copied()
    }

    /// Returns `None` once the `u32` id space is used up.
    pub fn intern(&mut self, key: &str) -> Option<u32> {
        let Self { text, ends, table, hasher } = self;
        let entry = table.entry(
            hasher.hash_one(key),
            |&ix| slice(text, ends, ix) == key,
            |&ix| hasher.hash_one(slice(text, ends, ix)),
        );
        match entry {
            hashbrown::hash_table::Entry::Occupied(found) => Some(*found.get()),
            hashbrown::hash_table::Entry::Vacant(slot) => {
                let ix = u32::try_from(ends.len()).ok().filter(|&ix| ix != u32::MAX)?;
                slot.insert(ix);
                text.push_str(key);
                ends.push(text.len());
                Some(ix)
            }
        }
    }
}

fn slice<'a>(text: &'a str, ends: &[usize], ix: u32) -> &'a str {
    let ix = ix as usize;
    &text[if ix == 0 { 0 } else { ends[ix - 1] }..ends[ix]]
}
