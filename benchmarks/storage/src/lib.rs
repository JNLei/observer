//! Storage trial for P2 (ADR-020): one adapter contract, one suite that every
//! adapter must pass, a Loki logs adapter, a ClickHouse logs and spans adapter
//! and a VictoriaTraces spans adapter, an exploratory bbolt logs and spans arm,
//! and the unscored OpenObserve peer run. It informs the owner's G2 storage engine
//! decision and selects nothing. Not part of the product backend. [`log_reads`] is the
//! private backend of `observe`'s draft log reads, for its synthetic trial only.

pub mod bbolt;
pub mod bbolt_proofs;
pub mod bbolt_server;
pub mod children;
pub mod clickhouse;
pub mod clickhouse_proofs;
pub mod clickhouse_server;
pub mod contract;
pub mod controls;
mod diagnosis;
pub mod harness;
pub mod layout;
pub mod layout_data;
pub mod log_reads;
pub mod loki;
#[cfg(test)]
mod memory;
pub mod peer;
pub mod process_crash;
pub mod promote;
pub mod recovery;
#[cfg(test)]
mod retrieval;
pub mod suite;
pub mod trace_record;
pub mod victoriatraces;
pub mod victoriatraces_proofs;
pub mod victoriatraces_server;
