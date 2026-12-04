//! Wires the Cursor-facing API routes.

pub mod bidi;
mod bugbot_fallback;
mod handlers;
pub mod proxy;
pub(crate) mod routes;
mod run_sse;

pub use handlers::router;
