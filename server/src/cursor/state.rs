//! Minimal shared runtime state for Cursor HTTP/Connect endpoints.
use std::sync::Arc;

use crate::{
    cursor::inference::RunInferenceService, provider::Provider, search::WebCache, store::Store,
};

#[derive(Clone)]
pub struct CursorState {
    store: Store,
    provider: Arc<dyn Provider>,
    web_cache: WebCache,
    run_inference: RunInferenceService,
}

impl CursorState {
    pub fn new(
        store: Store,
        provider: Arc<dyn Provider>,
        web_cache: WebCache,
        run_inference: RunInferenceService,
    ) -> Self {
        Self {
            store,
            provider,
            web_cache,
            run_inference,
        }
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    pub fn provider(&self) -> &Arc<dyn Provider> {
        &self.provider
    }

    pub fn web_cache(&self) -> &WebCache {
        &self.web_cache
    }

    pub fn run_inference(&self) -> &RunInferenceService {
        &self.run_inference
    }
}
