//! Errors raised while resolving a symbol's first archive date.
//!
//! [`StartDateError::UnknownSymbol`] is matched by the resolution loop (a typo
//! stays fatal) and the rest degrade to the configured start date when one is
//! available. The pair/run boundary converts them into [`AppError`].

use crate::AppError;
use crate::error::FailureReport;

/// A start-date lookup failure.
#[derive(Debug, thiserror::Error)]
pub(crate) enum StartDateError {
    /// HTTP transport error.
    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),
    /// Malformed JSON in the API response.
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    /// The exchange API rejected the request.
    #[error("api error: {message}")]
    Api {
        /// HTTP status code, when available.
        status: Option<u16>,
        /// Human-readable error message.
        message: String,
    },
    /// The exchange does not know the symbol.
    #[error("unknown symbol: {symbol}")]
    UnknownSymbol {
        /// The symbol the exchange rejected.
        symbol: String,
    },
    /// A timestamp in the response is not a valid date.
    #[error("date error: {0}")]
    Date(String),
    /// The S3 bucket listing is not parseable.
    #[error("archive listing is unparseable: {0}")]
    Listing(String),
    /// The lookup exhausted its retry window without an answer.
    #[error("retry window elapsed for {url}")]
    Exhausted {
        /// URL that did not answer in time.
        url: String,
    },
    /// The source was declared unavailable for this run after repeated
    /// exhausted lookups; no request was made.
    #[error("{name} unavailable after repeated failures")]
    Unavailable {
        /// Human-readable source name.
        name: &'static str,
    },
}

impl StartDateError {
    /// Whether this failure says something about the health of the whole
    /// source, rather than about one symbol or one response body.
    ///
    /// Only network-level failures count: an unknown symbol, an unparseable
    /// body or a bad timestamp is a property of that one lookup and must not
    /// trip the circuit for every other symbol.
    pub(crate) fn counts_towards_circuit(&self) -> bool {
        match self {
            Self::Http(_) | Self::Exhausted { .. } => true,
            Self::Api {
                status: Some(status),
                ..
            } => reqwest::StatusCode::from_u16(*status)
                .is_ok_and(dd_common::http::is_transient_status),
            Self::Api { status: None, .. }
            | Self::Json(_)
            | Self::UnknownSymbol { .. }
            | Self::Date(_)
            | Self::Listing(_)
            | Self::Unavailable { .. } => false,
        }
    }
}

impl From<StartDateError> for AppError {
    fn from(error: StartDateError) -> Self {
        match error {
            StartDateError::Http(error) => Self::Http(error),
            StartDateError::Json(error) => Self::Json(error),
            StartDateError::Api { status, message } => Self::Api { status, message },
            StartDateError::UnknownSymbol { symbol } => Self::UnknownSymbol { symbol },
            StartDateError::Date(message) => Self::Date(message),
            StartDateError::Listing(message) => Self::Data(FailureReport::new(format!(
                "archive listing is unparseable: {message}"
            ))),
            StartDateError::Exhausted { url } => Self::Data(FailureReport::new(format!(
                "retry window elapsed for {url}"
            ))),
            StartDateError::Unavailable { name } => Self::Data(FailureReport::new(format!(
                "{name} unavailable after repeated failures"
            ))),
        }
    }
}
