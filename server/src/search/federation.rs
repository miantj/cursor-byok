//! Aggregates and ranks results from search sources.
use std::{
    cmp::Ordering,
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use futures_util::stream::{FuturesUnordered, StreamExt};
use parking_lot::Mutex;

use crate::network::NetworkClients;

use super::{catalog, SearchEngine, SearchHit};

const RRF_K: f64 = 60.0;
const MAX_RESULTS: usize = 15;
const MIN_GOOD_ENGINES: usize = 2;
const SOFT_SETTLE_WINDOW: Duration = Duration::from_millis(1_500);
const HARD_SEARCH_DEADLINE: Duration = Duration::from_secs(6);
const RATE_LIMIT_COOLDOWN: Duration = Duration::from_secs(60);

#[derive(Clone, Copy)]
struct SearchBudgets {
    soft_settle_window: Duration,
    hard_deadline: Duration,
    rate_limit_cooldown: Duration,
}

impl SearchBudgets {
    const DEFAULT: Self = Self {
        soft_settle_window: SOFT_SETTLE_WINDOW,
        hard_deadline: HARD_SEARCH_DEADLINE,
        rate_limit_cooldown: RATE_LIMIT_COOLDOWN,
    };
}

#[derive(Clone)]
pub struct WebSearch {
    client: SearchClient,
    engines: Vec<SearchEngine>,
    cooldowns: Arc<Mutex<HashMap<&'static str, Instant>>>,
}

#[derive(Clone)]
enum SearchClient {
    Managed(NetworkClients),
    Direct(reqwest::Client),
}

#[derive(Debug, thiserror::Error)]
#[error("web search failed: {0}")]
pub struct SearchError(String);

impl WebSearch {
    pub fn built_in() -> Self {
        Self::with_engines(catalog::engines())
    }

    pub(crate) fn managed(clients: NetworkClients) -> Self {
        Self {
            client: SearchClient::Managed(clients),
            engines: catalog::engines(),
            cooldowns: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn with_engines<I, E>(engines: I) -> Self
    where
        I: IntoIterator<Item = E>,
        E: Into<SearchEngine>,
    {
        Self {
            client: SearchClient::Direct(reqwest::Client::new()),
            engines: engines.into_iter().map(Into::into).collect(),
            cooldowns: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn engine_ids(&self) -> Vec<&'static str> {
        self.engines.iter().map(SearchEngine::id).collect()
    }

    pub async fn search(&self, query: &str) -> Result<Vec<SearchHit>, SearchError> {
        self.search_with_budgets(query, SearchBudgets::DEFAULT)
            .await
    }

    async fn search_with_budgets(
        &self,
        query: &str,
        budgets: SearchBudgets,
    ) -> Result<Vec<SearchHit>, SearchError> {
        let query = query.trim();
        if query.is_empty() {
            return Err(SearchError("query is empty".into()));
        }
        let client = match &self.client {
            SearchClient::Managed(clients) => clients
                .default_client()
                .await
                .map_err(|error| SearchError(format!("HTTP client failed: {error}")))?,
            SearchClient::Direct(client) => client.clone(),
        };

        let now = Instant::now();
        let active_engines: Vec<&SearchEngine> = {
            let mut cooldowns = self.cooldowns.lock();
            cooldowns.retain(|_, until| *until > now);
            self.engines
                .iter()
                .filter(|engine| {
                    if cooldowns.contains_key(engine.id()) {
                        tracing::debug!(
                            engine = engine.id(),
                            "skipping rate-limited search engine during cooldown"
                        );
                        false
                    } else {
                        true
                    }
                })
                .collect()
        };
        if active_engines.is_empty() {
            return Err(SearchError(
                "all search engines are temporarily rate-limited".into(),
            ));
        }

        let mut pending = FuturesUnordered::new();
        for engine in active_engines {
            let client = client.clone();
            pending.push(async move { (engine.id(), engine.search(&client, query).await) });
        }

        let mut merged = HashMap::<String, SearchHit>::new();
        let mut failures = Vec::new();
        let mut good_engines = 0usize;
        let hard_deadline = tokio::time::Instant::now() + budgets.hard_deadline;
        let mut soft_deadline_armed = false;
        let deadline_sleep = tokio::time::sleep_until(hard_deadline);
        tokio::pin!(deadline_sleep);

        while !pending.is_empty() {
            let next = tokio::select! {
                biased;
                next = pending.next() => next,
                _ = &mut deadline_sleep => {
                    let timed_out = pending.len();
                    tracing::debug!(
                        good_engines,
                        remaining = timed_out,
                        "stopping search fan-out at deadline"
                    );
                    if timed_out > 0 {
                        failures.push(format!("{timed_out} timed out"));
                    }
                    break;
                }
            };
            let Some((engine_id, response)) = next else {
                break;
            };
            match response {
                Ok(results) if !results.is_empty() => {
                    tracing::debug!(
                        engine = engine_id,
                        results = results.len(),
                        "search engine completed"
                    );
                    merge(&mut merged, engine_id, results);
                    good_engines += 1;
                    if good_engines >= MIN_GOOD_ENGINES && !soft_deadline_armed {
                        soft_deadline_armed = true;
                        let soft = tokio::time::Instant::now() + budgets.soft_settle_window;
                        deadline_sleep.as_mut().reset(soft.min(hard_deadline));
                    }
                }
                Ok(_) => {
                    tracing::debug!(engine = engine_id, "search engine returned no results");
                    failures.push(engine_id.to_string());
                }
                Err(error) => {
                    if error.starts_with("HTTP 429") {
                        self.cooldowns
                            .lock()
                            .insert(engine_id, Instant::now() + budgets.rate_limit_cooldown);
                    }
                    tracing::warn!(engine = engine_id, %error, "search engine failed");
                    failures.push(engine_id.to_string());
                }
            }
        }
        if merged.is_empty() {
            return Err(SearchError(format!(
                "no results from engines: {}",
                failures.join(", ")
            )));
        }
        let mut results = merged.into_values().collect::<Vec<_>>();
        results.sort_by(|left, right| {
            right
                .score
                .partial_cmp(&left.score)
                .unwrap_or(Ordering::Equal)
                .then_with(|| left.url.cmp(&right.url))
        });
        results.truncate(MAX_RESULTS);
        Ok(results)
    }
}

impl Default for WebSearch {
    fn default() -> Self {
        Self::built_in()
    }
}

fn merge(merged: &mut HashMap<String, SearchHit>, engine: &'static str, results: Vec<SearchHit>) {
    for (rank, mut result) in results.into_iter().enumerate() {
        let score = 1.0 / (RRF_K + rank as f64 + 1.0);
        match merged.get_mut(&result.url) {
            Some(existing) => {
                // Reciprocal Rank Fusion sums one term per ranked list. One
                // engine listing a URL more than once is still one list, so
                // only its best rank counts; a later repeat contributes
                // nothing but its snippet.
                if !existing.engines.contains(&engine) {
                    existing.score += score;
                    existing.engines.push(engine);
                }
                if result.chunk.len() > existing.chunk.len() {
                    existing.chunk = result.chunk;
                }
            }
            None => {
                result.score = score;
                merged.insert(result.url.clone(), result);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hit(url: &str, engine: &'static str, chunk: &str) -> SearchHit {
        SearchHit::new("title", url, chunk, vec![engine])
    }

    fn rrf(rank: usize) -> f64 {
        1.0 / (RRF_K + rank as f64 + 1.0)
    }

    #[test]
    fn an_engine_that_lists_one_url_twice_contributes_a_single_rrf_term() {
        let mut merged = HashMap::new();
        merge(
            &mut merged,
            "duckduckgo",
            vec![
                hit("https://example.com/p", "duckduckgo", "short"),
                hit("https://example.com/p", "duckduckgo", "longer snippet"),
            ],
        );

        let entry = &merged["https://example.com/p"];
        assert_eq!(entry.engines, vec!["duckduckgo"]);
        assert_eq!(entry.score, rrf(0));
        assert_eq!(entry.chunk, "longer snippet");
    }

    #[test]
    fn two_engines_that_agree_on_a_url_still_sum_both_ranks() {
        let mut merged = HashMap::new();
        merge(
            &mut merged,
            "google",
            vec![hit("https://example.com/p", "google", "a")],
        );
        merge(
            &mut merged,
            "bing",
            vec![
                hit("https://example.com/other", "bing", "b"),
                hit("https://example.com/p", "bing", "c"),
            ],
        );

        let entry = &merged["https://example.com/p"];
        assert_eq!(entry.engines, vec!["google", "bing"]);
        assert_eq!(entry.score, rrf(0) + rrf(1));
    }

    #[test]
    fn agreement_between_engines_outranks_one_engine_repeating_itself() {
        let mut merged = HashMap::new();
        merge(
            &mut merged,
            "duckduckgo",
            vec![
                hit("https://example.com/repeated", "duckduckgo", "a"),
                hit("https://example.com/repeated", "duckduckgo", "b"),
                hit("https://example.com/agreed", "duckduckgo", "c"),
            ],
        );
        merge(
            &mut merged,
            "brave",
            vec![hit("https://example.com/agreed", "brave", "d")],
        );

        assert!(
            merged["https://example.com/agreed"].score
                > merged["https://example.com/repeated"].score
        );
    }

    #[tokio::test]
    async fn soft_deadline_returns_without_waiting_for_hanging_engine() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        async fn spawn_json_server(delay: Duration, url_value: &'static str) -> String {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                if let Ok((mut socket, _)) = listener.accept().await {
                    let mut buf = [0u8; 512];
                    let _ = socket.read(&mut buf).await;
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    let body = format!(
                        r#"{{"items":[{{"title":"t","link":"{url_value}","snippet":"s"}}]}}"#
                    );
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = socket.write_all(resp.as_bytes()).await;
                }
            });
            format!("http://{addr}/?q={{query}}")
        }

        let fast1 = spawn_json_server(Duration::ZERO, "https://example.com/1").await;
        let fast2 = spawn_json_server(Duration::ZERO, "https://example.com/2").await;
        let hanging = spawn_json_server(Duration::from_secs(10), "https://example.com/slow").await;

        let search = WebSearch::with_engines([
            super::super::JsonEngine::new(
                "fast1", fast1, "/items", "/title", "/link", "/snippet", None,
            ),
            super::super::JsonEngine::new(
                "fast2", fast2, "/items", "/title", "/link", "/snippet", None,
            ),
            super::super::JsonEngine::new(
                "hanging", hanging, "/items", "/title", "/link", "/snippet", None,
            ),
        ]);
        let budgets = SearchBudgets {
            soft_settle_window: Duration::from_millis(50),
            hard_deadline: Duration::from_secs(2),
            rate_limit_cooldown: RATE_LIMIT_COOLDOWN,
        };

        let started = Instant::now();
        let hits = search.search_with_budgets("rust", budgets).await.unwrap();
        assert!(started.elapsed() < Duration::from_millis(600));
        assert_eq!(hits.len(), 2);
    }

    #[tokio::test]
    async fn hard_deadline_timeout_reports_timed_out_engines() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _server = tokio::spawn(async move {
            let Ok((_socket, _)) = listener.accept().await else {
                return;
            };
            tokio::time::sleep(Duration::from_secs(10)).await;
        });

        let search = WebSearch::with_engines([super::super::JsonEngine::new(
            "hanging",
            format!("http://{addr}/?q={{query}}"),
            "/items",
            "/title",
            "/link",
            "/snippet",
            None,
        )]);
        let budgets = SearchBudgets {
            soft_settle_window: Duration::from_millis(20),
            hard_deadline: Duration::from_millis(80),
            rate_limit_cooldown: RATE_LIMIT_COOLDOWN,
        };
        let error = search
            .search_with_budgets("rust", budgets)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("1 timed out"), "unexpected error: {error}");
    }

    #[tokio::test]
    async fn rate_limited_engine_is_skipped_during_cooldown() {
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let limited_calls = Arc::new(AtomicUsize::new(0));
        let limited_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let limited_addr = limited_listener.local_addr().unwrap();
        let limited_calls_task = limited_calls.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = limited_listener.accept().await {
                limited_calls_task.fetch_add(1, AtomicOrdering::SeqCst);
                let mut buf = [0u8; 512];
                let _ = socket.read(&mut buf).await;
                let _ = socket
                    .write_all(b"HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\n\r\n")
                    .await;
            }
        });

        let ok_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ok_addr = ok_listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = ok_listener.accept().await {
                let mut buf = [0u8; 512];
                let _ = socket.read(&mut buf).await;
                let body =
                    r#"{"items":[{"title":"ok","link":"https://example.com/ok","snippet":"s"}]}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = socket.write_all(resp.as_bytes()).await;
            }
        });

        let search = WebSearch::with_engines([
            super::super::JsonEngine::new(
                "brave",
                format!("http://{limited_addr}/?q={{query}}"),
                "/items",
                "/title",
                "/link",
                "/snippet",
                None,
            ),
            super::super::JsonEngine::new(
                "ok",
                format!("http://{ok_addr}/?q={{query}}"),
                "/items",
                "/title",
                "/link",
                "/snippet",
                None,
            ),
        ]);
        let budgets = SearchBudgets {
            soft_settle_window: SOFT_SETTLE_WINDOW,
            hard_deadline: HARD_SEARCH_DEADLINE,
            rate_limit_cooldown: Duration::from_secs(30),
        };

        let first = search.search_with_budgets("q1", budgets).await.unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(limited_calls.load(AtomicOrdering::SeqCst), 1);

        let second = search.search_with_budgets("q2", budgets).await.unwrap();
        assert_eq!(second.len(), 1);
        assert_eq!(limited_calls.load(AtomicOrdering::SeqCst), 1);
    }
}
