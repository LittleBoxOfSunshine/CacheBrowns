//! Fallible reads use `try_get`, `try_peek`, and `try_retrieve` to distinguish operational errors
//! from missing data. The original `Option` methods remain compatibility APIs; implementations
//! provided by this crate report errors through `tracing` before converting them to missing data.
//! Install a tracing subscriber to observe best-effort persistence, promotion, and cleanup failures.
//!
//! Existing custom implementations remain supported by default adapters. To retain error causes,
//! fallible sources must override both `try_retrieve` and `try_retrieve_with_hint`, and HTTP fetchers
//! should override `try_create_request`/`try_fetch`. Causes already discarded by legacy `Option`
//! implementations cannot be recovered. Error boxes require `Send + Sync` so joined callers can
//! share failures without erasing the original cause.

pub mod hydration;
pub mod managed_cache;
pub mod source_of_record;
pub mod store;

/// Result with type erasure for propagating arbitrary errors, including across shared source calls.
pub type CacheBrownsResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

pub(crate) fn report_error(operation: &str, error: &(dyn std::error::Error + Send + Sync)) {
    tracing::warn!(operation, error = %error, "cache operation failed");
}

pub(crate) fn legacy_lookup<T>(result: CacheBrownsResult<Option<T>>, operation: &str) -> Option<T> {
    match result {
        Ok(value) => value,
        Err(error) => {
            report_error(operation, error.as_ref());
            None
        }
    }
}
