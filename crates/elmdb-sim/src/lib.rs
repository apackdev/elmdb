#![forbid(unsafe_code)]

//! Deterministic simulation harness (`SimKvStore`, `SimClock`, `SimRng`)
//! for crash, fault-injection, and MVCC verification of elmdb.

pub mod clock;
pub mod kv;
pub mod rng;

pub use clock::SimClock;
pub use kv::{SimKvConfig, SimKvStore};
pub use rng::SimRng;
