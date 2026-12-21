//! Wires the Cursor-facing API routes.

pub mod bidi;
mod handlers;
pub mod proxy;
pub(crate) mod routes;

pub use handlers::router;
