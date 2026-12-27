//! Serves previously cached web content from the existing server.
use std::{
    fs,
    path::PathBuf,
    sync::Arc,
    time::{Duration, SystemTime},
};

use axum::Router;
use tower_http::services::ServeDir;

use crate::{config::managed_data_dir, Error, Result};

const CACHE_ROUTE: &str = "/web-cache";
const MAX_CACHE_FILES: usize = 100;
const MAX_CACHE_BYTES: u64 = 32 * 1024 * 1024;
const MAX_CACHE_AGE: Duration = Duration::from_secs(7 * 24 * 60 * 60);

#[derive(Clone, Default)]
pub struct WebCache {
    inner: Option<Arc<WebCacheInner>>,
}

struct WebCacheInner {
    directory: PathBuf,
}

impl WebCache {
    pub fn managed() -> Result<Self> {
        Self::at(managed_data_dir()?.join("cache").join("web"))
    }

    pub fn at(directory: PathBuf) -> Result<Self> {
        fs::create_dir_all(&directory)?;
        Ok(Self {
            inner: Some(Arc::new(WebCacheInner { directory })),
        })
    }

    pub async fn prune(&self) -> Result<usize> {
        let Some(inner) = &self.inner else {
            return Ok(0);
        };
        let directory = inner.directory.clone();
        tokio::task::spawn_blocking(move || prune_directory(&directory))
            .await
            .map_err(|error| Error::Store(format!("web cache prune task failed: {error}")))?
    }

    pub fn router(&self) -> Router {
        let Some(inner) = &self.inner else {
            return Router::new();
        };
        Router::new().nest_service(CACHE_ROUTE, ServeDir::new(inner.directory.clone()))
    }

    #[cfg(test)]
    fn directory(&self) -> &std::path::Path {
        &self.inner.as_ref().expect("enabled web cache").directory
    }
}

fn prune_directory(directory: &std::path::Path) -> Result<usize> {
    let now = SystemTime::now();
    let mut entries = Vec::new();
    let Ok(read_dir) = fs::read_dir(directory) else {
        return Ok(0);
    };
    for entry in read_dir.flatten() {
        let path = entry.path();
        if path.extension().is_none_or(|ext| ext != "txt") {
            continue;
        }
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        if !metadata.is_file() {
            continue;
        }
        let Ok(modified) = metadata.modified() else {
            continue;
        };
        entries.push((path, modified, metadata.len()));
    }
    // Keep newest files first.
    entries.sort_by_key(|entry| std::cmp::Reverse(entry.1));
    let mut removed = 0usize;
    let mut kept_files = 0usize;
    let mut kept_bytes = 0u64;
    for (path, modified, size) in entries {
        let expired = now
            .duration_since(modified)
            .is_ok_and(|age| age > MAX_CACHE_AGE);
        if expired
            || kept_files >= MAX_CACHE_FILES
            || kept_bytes.saturating_add(size) > MAX_CACHE_BYTES
        {
            if fs::remove_file(&path).is_ok() {
                removed += 1;
            }
        } else {
            kept_files += 1;
            kept_bytes = kept_bytes.saturating_add(size);
        }
    }
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use axum::{
        body::{to_bytes, Body},
        http::{Request, StatusCode},
    };
    use tempfile::tempdir;
    use tower::ServiceExt;

    use super::WebCache;

    #[tokio::test]
    async fn prune_only_counts_and_deletes_cached_text_files() {
        let directory = tempdir().unwrap();
        let cache = WebCache::at(directory.path().to_owned()).unwrap();
        let old = std::time::SystemTime::now() - std::time::Duration::from_secs(9 * 86400);
        for name in ["expired.txt", "other.bin"] {
            std::fs::File::create(cache.directory().join(name))
                .unwrap()
                .set_modified(old)
                .unwrap();
        }
        std::fs::write(cache.directory().join("keep.txt"), "recent").unwrap();
        std::fs::File::create(cache.directory().join("large.bin"))
            .unwrap()
            .set_len(super::MAX_CACHE_BYTES)
            .unwrap();
        std::fs::create_dir(cache.directory().join("nested.txt")).unwrap();
        assert_eq!(cache.prune().await.unwrap(), 1);
        assert!(!cache.directory().join("expired.txt").exists());
        for name in ["keep.txt", "other.bin", "large.bin", "nested.txt"] {
            assert!(cache.directory().join(name).exists());
        }
    }

    #[tokio::test]
    async fn serves_cached_content_from_existing_router() {
        let directory = tempdir().unwrap();
        let cache = WebCache::at(directory.path().join("cache").join("web")).unwrap();
        let name = "cached.txt";
        std::fs::write(cache.directory().join(name), "complete fetched content").unwrap();

        let response = cache
            .router()
            .oneshot(
                Request::get(format!("/web-cache/{name}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            to_bytes(response.into_body(), usize::MAX).await.unwrap(),
            "complete fetched content"
        );
    }
}
