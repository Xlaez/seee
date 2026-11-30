//! Wire protocols. Encoders write into fixed-size, reusable buffers so the
//! lighting pacer's hot path never allocates; parsers borrow from the input
//! and exist for tests, monitoring, and (later) merge/sniff features.

pub mod artnet;
pub mod midi;
pub mod mqtt;
pub mod sacn;
pub mod serial;
