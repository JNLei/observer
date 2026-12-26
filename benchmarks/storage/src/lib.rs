//! Storage trial for P2 (ADR-020): one adapter contract, one suite that every
//! adapter must pass, and a Loki logs adapter. It informs the owner's G2 storage
//! engine decision and selects nothing. Not part of the product backend.

pub mod contract;
pub mod controls;
pub mod harness;
pub mod loki;
#[cfg(test)]
mod memory;
pub mod promote;
pub mod suite;
