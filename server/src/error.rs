//! Defines the server-wide error type and error conversions.
use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProviderErrorKind {
    RateLimit,
    Overloaded,
    InputTokenLimit,
    OutputTokenLimit,
    Authentication,
    Permission,
    ContentFilter,
    Transient,
    Unknown,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("configuration error: {0}")]
    Config(String),
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("provider error: {0}")]
    Provider(String),
    #[error("provider error: {message}")]
    ProviderResponse {
        message: String,
        kind: ProviderErrorKind,
        retryable: bool,
        retry_after: Option<std::time::Duration>,
    },
    #[error("store error: {0}")]
    Store(String),
    #[error("run was cancelled")]
    Cancelled,
    #[error("run not found: {0}")]
    RunNotFound(String),
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    #[error("database migration error: {0}")]
    Migration(#[from] sqlx::migrate::MigrateError),
    #[error(
        "database migration stage '{stage}' timed out after {timeout_seconds} seconds; close other Cursor BYOK processes and try again"
    )]
    MigrationTimeout { stage: String, timeout_seconds: u64 },
    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("protobuf decode error: {0}")]
    Decode(#[from] prost::DecodeError),
    #[error("protobuf encode error: {0}")]
    Encode(#[from] prost::EncodeError),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

pub(crate) fn error_detail(error: &dyn std::error::Error) -> String {
    let mut detail = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        let cause_text = cause.to_string();
        if !cause_text.is_empty() && !detail.ends_with(&cause_text) {
            detail.push_str(": ");
            detail.push_str(&cause_text);
        }
        source = cause.source();
    }
    detail
}

impl Error {
    pub(crate) fn is_retryable(&self) -> bool {
        match self {
            Self::ProviderResponse { retryable, .. } => *retryable,
            Self::Http(error) => {
                error.is_timeout() || error.is_connect() || Self::is_truncated_http_body(error)
            }
            _ => false,
        }
    }

    pub(crate) fn retry_after(&self) -> Option<std::time::Duration> {
        match self {
            Self::ProviderResponse { retry_after, .. } => *retry_after,
            _ => None,
        }
    }

    pub(crate) fn provider_error_kind(&self) -> ProviderErrorKind {
        match self {
            Self::ProviderResponse { kind, .. } => *kind,
            Self::Http(error)
                if error.is_timeout()
                    || error.is_connect()
                    || Self::is_truncated_http_body(error) =>
            {
                ProviderErrorKind::Transient
            }
            _ => ProviderErrorKind::Unknown,
        }
    }

    pub(crate) fn is_truncated_http_body(error: &reqwest::Error) -> bool {
        use std::{error::Error as _, io::ErrorKind};

        if error.is_body() {
            return true;
        }
        // reqwest can report an interrupted chunked transfer as a decode error.
        if !error.is_decode() {
            return false;
        }
        let mut source = error.source();
        while let Some(cause) = source {
            if cause.downcast_ref::<std::io::Error>().is_some_and(|error| {
                matches!(
                    error.kind(),
                    ErrorKind::UnexpectedEof
                        | ErrorKind::ConnectionReset
                        | ErrorKind::ConnectionAborted
                )
            }) {
                return true;
            }
            source = cause.source();
        }
        false
    }

    pub(crate) fn transient_provider(message: impl Into<String>) -> Self {
        Self::ProviderResponse {
            message: message.into(),
            kind: ProviderErrorKind::Transient,
            retryable: true,
            retry_after: None,
        }
    }
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let status = match self {
            Self::Config(_) | Self::Protocol(_) | Self::Decode(_) | Self::Json(_) => {
                StatusCode::BAD_REQUEST
            }
            Self::RunNotFound(_) => StatusCode::NOT_FOUND,
            Self::Provider(_) | Self::ProviderResponse { .. } | Self::Http(_) => {
                StatusCode::BAD_GATEWAY
            }
            Self::Cancelled => StatusCode::CONFLICT,
            Self::Store(_)
            | Self::Database(_)
            | Self::Migration(_)
            | Self::MigrationTimeout { .. }
            | Self::Encode(_)
            | Self::Io(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        // 所有回给 UI 的错误统一落日志,否则失败原因只出现在前端提示里。
        let message = error_detail(&self);
        tracing::warn!(%status, error = %message, "request failed");
        let code = match status {
            StatusCode::BAD_REQUEST => "invalid_argument",
            StatusCode::NOT_FOUND => "not_found",
            StatusCode::CONFLICT => "aborted",
            StatusCode::BAD_GATEWAY => "unavailable",
            _ => "internal",
        };
        (
            status,
            Json(serde_json::json!({ "code": code, "message": message })),
        )
            .into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::{error_detail, Error};

    #[derive(Debug)]
    struct Leaf;

    impl std::fmt::Display for Leaf {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("reset")
        }
    }

    impl std::error::Error for Leaf {}

    #[derive(Debug)]
    struct Wrap(Leaf);

    impl std::fmt::Display for Wrap {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("sending")
        }
    }

    impl std::error::Error for Wrap {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(&self.0)
        }
    }

    #[test]
    fn error_detail_keeps_the_source_chain() {
        assert_eq!(error_detail(&Wrap(Leaf)), "sending: reset");
    }

    #[test]
    fn error_detail_deduplicates_inlined_source_display() {
        let error = Error::Io(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "operation timed out",
        ));
        assert_eq!(error_detail(&error), "io error: operation timed out");
    }

    #[tokio::test]
    async fn only_interrupted_chunked_bodies_are_retryable() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        for (tail, retryable) in [("", true), ("X\r\n", false)] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0_u8; 1024];
                let _ = socket.read(&mut request).await;
                socket
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n",
                    )
                    .await
                    .unwrap();
                socket.write_all(tail.as_bytes()).await.unwrap();
            });
            let error = client
                .get(format!("http://{address}"))
                .send()
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap_err();
            assert_eq!(Error::Http(error).is_retryable(), retryable, "{tail:?}");
        }
    }
}
