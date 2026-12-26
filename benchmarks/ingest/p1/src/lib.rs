//! The parts of the P1 rig that the storage trial reuses: the canonical corpus,
//! the OTLP wire helpers and the reconciler. The `p1-bench` binary is built on
//! the same modules.

// The wire decoders report only an HTTP status, or nothing; a public library
// target would otherwise ask them for an error type.
#![allow(clippy::result_unit_err)]

pub mod reconcile;
pub mod record;
pub mod wire;
