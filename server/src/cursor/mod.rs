//! Exposes the Cursor protocol adapter for local_loop inference and IDE services.

pub mod inference;
pub mod protocol;
pub mod services;
mod state;

pub use state::CursorState;
