//! i3cm-shipper: ships the i3cm backup journal, encrypted per set, to S3-compatible targets
//! with Object Lock; replicates out of house; fetches for a restore.

pub mod alerts;
pub mod config;
pub mod crypto;
pub mod fetch;
pub mod journal;
pub mod keys;
pub mod layout;
pub mod mock;
pub mod replicate;
pub mod sets;
pub mod ship;
pub mod source;
pub mod state;
pub mod store;
