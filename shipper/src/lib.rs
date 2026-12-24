//! i3cm-shipper: the backup drone. It reads the kernel's routes for backup readers and ships
//! every tenant's transactions, sealed per set, to S3-compatible targets with Object Lock;
//! replicates out of house; fetches for a restore.

pub mod alerts;
pub mod config;
pub mod crypto;
pub mod deploy;
pub mod discovery;
pub mod fetch;
pub mod journal;
pub mod keys;
pub mod layout;
pub mod mock;
pub mod objects;
pub mod replicate;
pub mod runlog;
pub mod sets;
pub mod ship;
pub mod source;
pub mod state;
pub mod store;
pub mod tasks;
pub mod tenant_targets;
pub mod tls;
