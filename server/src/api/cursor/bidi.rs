//! Minimal BidiAppend payload helpers for `http1_sse` `RunInference` shims.
use crate::{cursor::protocol::proto::aiserver::v1 as ai, Error, Result};

pub(crate) fn extract_payload(request: &ai::BidiAppendRequest) -> Result<(&str, Vec<u8>)> {
    let request_id = request
        .request_id
        .as_ref()
        .map(|id| id.request_id.as_str())
        .filter(|id| !id.is_empty())
        .ok_or_else(|| Error::Protocol("BidiAppend request_id is required".into()))?;
    let payload = match (request.data.as_str(), request.data_binary.as_slice()) {
        ("", []) => {
            return Err(Error::Protocol(
                "BidiAppend contains no client message".into(),
            ));
        }
        ("", payload) => payload.to_vec(),
        (data, []) => hex::decode(data)
            .map_err(|error| Error::Protocol(format!("invalid BidiAppend hex: {error}")))?,
        _ => {
            return Err(Error::Protocol(
                "BidiAppend must use a single payload encoding".into(),
            ));
        }
    };
    Ok((request_id, payload))
}

pub(super) fn append_response() -> axum::http::Response<axum::body::Body> {
    axum::http::Response::builder()
        .header(axum::http::header::CONTENT_TYPE, "application/proto")
        .body(axum::body::Body::empty())
        .expect("static append response")
}
