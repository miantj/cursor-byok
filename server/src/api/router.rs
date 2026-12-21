//! Builds the top-level server router.

use crate::{cursor::CursorState, network::NetworkClients, Result};

pub fn router(state: CursorState, clients: NetworkClients) -> Result<axum::Router> {
    super::cursor::router(state, clients)
}
