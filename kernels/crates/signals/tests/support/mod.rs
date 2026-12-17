use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray, TimestampMillisecondArray, UInt32Array};

pub const MINUTE: i64 = 60_000;
pub const HOUR: i64 = 60 * MINUTE;

/// `SplitMix64`.
pub struct Random(pub u64);

impl Random {
    pub fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    }

    pub fn uniform(&mut self) -> f64 {
        (self.below(1 << 53) as f64 + 0.5) / (1_u64 << 53) as f64
    }

    pub fn normal(&mut self) -> f64 {
        (-2.0 * self.uniform().ln()).sqrt() * (std::f64::consts::TAU * self.uniform()).cos()
    }

    pub fn skewed(&mut self) -> f64 {
        self.normal().exp()
    }
}

#[derive(Clone)]
pub struct Arrival {
    pub id: String,
    pub key: String,
    pub at: i64,
    pub partition: u32,
    pub x: f64,
}

/// As a log keeps them.
pub fn batch(arrivals: &[Arrival]) -> RecordBatch {
    let data = arrivals.iter().map(|a| format!(r#"{{"other": [1e999, {{}}], "account": "{}", "x": {}}}"#, a.key, a.x));
    let times = || TimestampMillisecondArray::from_iter_values(arrivals.iter().map(|a| a.at));
    let columns: [(&str, ArrayRef); 7] = [
        ("id", Arc::new(StringArray::from_iter_values(arrivals.iter().map(|a| &a.id)))),
        ("type", Arc::new(StringArray::from_iter_values(arrivals.iter().map(|_| "measured")))),
        ("time", Arc::new(times())),
        ("taken", Arc::new(times())),
        ("partition", Arc::new(UInt32Array::from_iter_values(arrivals.iter().map(|a| a.partition)))),
        ("data", Arc::new(StringArray::from_iter_values(data))),
        ("trace", Arc::new(StringArray::new_null(arrivals.len()))),
    ];
    RecordBatch::try_from_iter_with_nullable(columns.map(|(name, column)| (name, column, true)))
        .expect("columns have one length")
}

/// The definition of a program without its folds.
pub fn program(shape: &str, folds: &str) -> kite_signals::Program {
    let json = format!(
        r#"{{"event": "measured", "ends": [{{"field": "account", "prefix": ""}}],
        "fields": [{{"name": "x", "kind": "number"}}], "slots": [[{{"leaf": {{"field": 0}}}}]], {shape}, {folds}}}"#
    );
    kite_signals::Program::parse(&json).expect("the program is valid")
}
