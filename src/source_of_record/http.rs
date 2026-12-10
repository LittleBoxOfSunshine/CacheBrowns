use std::{borrow::Borrow, time::SystemTime};

use http::{Request, Response, StatusCode};
use http_cache_semantics::{AfterResponse, BeforeRequest, CacheOptions, CachePolicy};
use serde::{Deserialize, Serialize};

use crate::source_of_record::SourceOfRecord;

/// Implements an HTTP [`SourceOfRecord`] that respects cache control headers by wrapping an
/// implementation of [`HttpFetcher`]. Follows RFC 9111 storage eligibility and RFC 6585
/// prohibitions. Negative caching is conservatively limited to 410 Gone.
///
/// RFC 9110 permits, but does not require, caching some other negative responses. We decline
/// those: a 404 can reflect eventual consistency, and other errors can resolve after changes
/// to authorization, the request, or server availability. Only 410 explicitly signals likely
/// permanent removal; it still obeys storage directives and normal freshness limits.
pub struct HttpDataSourceOfRecord<F> {
    fetcher: F,
    cache_options: CacheOptions,
}

impl<F> HttpDataSourceOfRecord<F> {
    /// Create a [`HttpDataSourceOfRecord`] with default values for [`CacheOptions`]. The defaults
    /// are from [`DEFAULT_CACHE_OPTIONS`]
    pub fn new(fetcher: F) -> Self {
        Self {
            fetcher,
            cache_options: DEFAULT_CACHE_OPTIONS,
        }
    }

    /// Create the `HttpDataSourceOfRecord` with custom values for [`CacheOptions`].
    pub fn new_with_custom_cache_options(fetcher: F, cache_options: CacheOptions) -> Self {
        Self {
            fetcher,
            cache_options,
        }
    }
}

/// A usable HTTP fetch response, with new data or a bodyless revalidation result.
#[derive(Debug)]
pub enum FetchResponse<B, V> {
    /// A response other than 304 with its extracted application value.
    Modified { response: Response<B>, value: V },
    /// A 304 response whose metadata can revalidate an existing value.
    NotModified { response: Response<B> },
}

/// An HTTP client that can retrieve and extract values. Users of implementations of this trait can
/// abstract out the request generation, data fetch, and parse operations, allowing them to
/// implement generic logic for HTTP operations such as integrating with cache control headers.
#[trait_variant::make(Send + Sync)]
pub trait HttpFetcher {
    type Key: Clone + Send + Sync;
    type Value: Clone + Send + Sync;
    type RequestBody: Clone + Send + Sync;
    type ResponseBody: Send + Sync;

    /// Create (not send) a [`Request`] for the given key. Implementors don't need to consider cache
    /// control headers. Create the request as you normally would if caching wasn't considered.
    ///
    /// Return `None` if the request cannot be created for some reason (e.g. if auth headers are
    /// required and a login attempt failed).
    async fn create_request(&self, key: &Self::Key) -> Option<Request<Self::RequestBody>>;

    /// Execute the [`Request`]. Do **not** modify the request in *any* way before sending it. The
    /// user of your implementation will potentially inject cache-control headers. Any headers that
    /// you need to inject should have already been added in [`create_request`][`HttpFetcher::create_request`].
    ///
    /// When a stored response is stale, the request is sent with revalidation headers
    /// (`If-None-Match` for `ETag` validators, `If-Modified-Since` for `Last-Modified`). The server
    /// may answer `304 Not Modified`: return [`FetchResponse::NotModified`] without a new value.
    /// Otherwise, return [`FetchResponse::Modified`] with an extracted value. Return [`None`]
    /// when no usable response or required application value was received.
    async fn fetch(
        &self,
        request: Request<Self::RequestBody>,
    ) -> Option<FetchResponse<Self::ResponseBody, Self::Value>>;
}

/// Default [`CacheOptions`] when custom ones aren't provided.
pub const DEFAULT_CACHE_OPTIONS: CacheOptions = CacheOptions {
    shared: false,
    cache_heuristic: 0.1,
    immutable_min_time_to_live: std::time::Duration::from_secs(24 * 3600),
    ignore_cargo_cult: true,
};

impl<F> SourceOfRecord for HttpDataSourceOfRecord<F>
where
    F: HttpFetcher,
{
    type Key = F::Key;
    type Value = HttpRecord<F::Value>;

    async fn retrieve<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) -> Option<Self::Value> {
        let request = self.fetcher.create_request(key.borrow()).await?;
        self.fetch_value(&request).await
    }

    // TODO: Play around with CoW wrapped Value to avoid unnecessary cloning when the value is fresh.
    // This could be attempted by composing type provided to the template or become a part of the trait itself.
    async fn retrieve_with_hint<Q: Borrow<Self::Key> + Sync, V: Borrow<Self::Value> + Sync>(
        &self,
        key: &Q,
        current_value: &V,
    ) -> Option<Self::Value> {
        let request = self.fetcher.create_request(key.borrow()).await?;
        let current = current_value.borrow();

        match current
            .cache_policy
            .before_request(&request, SystemTime::now())
        {
            BeforeRequest::Fresh(_) => Some(current.clone()),
            BeforeRequest::Stale {
                request: revalidation,
                matches: true,
            } => {
                let revalidation = Request::from_parts(revalidation, request.into_body());
                self.revalidate(current, revalidation).await
            }
            // The stored response is for a different resource, so its validators don't apply.
            BeforeRequest::Stale { matches: false, .. } => self.fetch_value(&request).await,
        }
    }

    // TODO: This exposes a new concept, non-cacheable values. Consider if and how this should work with the managed cache concept.
    async fn is_valid(&self, _key: &Self::Key, value: &Self::Value) -> bool {
        value.cache_policy.is_storable() && !value.cache_policy.is_stale(SystemTime::now())
    }
}

impl<F> HttpDataSourceOfRecord<F>
where
    F: HttpFetcher,
{
    async fn fetch_value(
        &self,
        request: &Request<<F as HttpFetcher>::RequestBody>,
    ) -> Option<HttpRecord<<F as HttpFetcher>::Value>> {
        let FetchResponse::Modified { response, value } =
            self.fetcher.fetch(request.clone()).await?
        else {
            return None;
        };
        let cache_policy =
            CachePolicy::new_options(request, &response, SystemTime::now(), self.cache_options);
        HttpRecord::new(value, cache_policy, response.status())
    }

    /// Send a revalidation request built from the stored policy. A `304 Not Modified` keeps the
    /// stored value under a refreshed policy; a usable modified response replaces it.
    async fn revalidate(
        &self,
        current: &HttpRecord<<F as HttpFetcher>::Value>,
        request: Request<<F as HttpFetcher>::RequestBody>,
    ) -> Option<HttpRecord<<F as HttpFetcher>::Value>> {
        let fetched = self.fetcher.fetch(request.clone()).await?;
        let response = match &fetched {
            FetchResponse::Modified { response, .. } | FetchResponse::NotModified { response } => {
                response
            }
        };
        let (cache_policy, status, inner) = match (
            current
                .cache_policy
                .after_response(&request, response, SystemTime::now()),
            fetched,
        ) {
            (
                AfterResponse::NotModified(cache_policy, parts),
                FetchResponse::NotModified { .. },
            ) => (cache_policy, parts.status, current.inner.clone()),
            (
                AfterResponse::Modified(cache_policy, parts),
                FetchResponse::Modified { response, value },
            ) if response.status() != StatusCode::NOT_MODIFIED => {
                (cache_policy, parts.status, value)
            }
            _ => return None,
        };
        HttpRecord::new(inner, cache_policy, status)
    }
}

/// A value paired with the HTTP caching metadata needed to decide when it is stale and how to
/// revalidate it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HttpRecord<T> {
    inner: T,
    cache_policy: CachePolicy,
}

impl<T> HttpRecord<T> {
    fn new(inner: T, cache_policy: CachePolicy, status: StatusCode) -> Option<Self> {
        let negative = status.is_client_error() || status.is_server_error();
        (cache_policy.is_storable() && (!negative || status == StatusCode::GONE)).then_some(Self {
            inner,
            cache_policy,
        })
    }

    pub fn inner(&self) -> &T {
        &self.inner
    }

    pub fn into_inner(self) -> T {
        self.inner
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::VecDeque, sync::Mutex};

    use test_case::test_case;

    use super::*;
    use crate::{
        hydration::{CacheLookupSuccess, Hydrator, pull::PullHydrator},
        store::memory::MemoryStore,
    };

    type FetchResult = FetchResponse<(), String>;

    #[derive(Default)]
    struct MockFetcher {
        responses: Mutex<VecDeque<Option<FetchResult>>>,
        requests: Mutex<Vec<Request<()>>>,
        cannot_create_request: bool,
    }

    impl MockFetcher {
        fn responding(responses: Vec<Option<FetchResult>>) -> Self {
            Self {
                responses: Mutex::new(responses.into()),
                ..Default::default()
            }
        }

        fn without_requests() -> Self {
            Self {
                cannot_create_request: true,
                ..Default::default()
            }
        }

        fn requests(&self) -> Vec<Request<()>> {
            self.requests.lock().unwrap().clone()
        }
    }

    impl HttpFetcher for MockFetcher {
        type Key = u32;
        type Value = String;
        type RequestBody = ();
        type ResponseBody = ();

        async fn create_request(&self, key: &u32) -> Option<Request<()>> {
            if self.cannot_create_request {
                return None;
            }

            Some(
                Request::builder()
                    .method("GET")
                    .uri(format!("http://example.com/{key}"))
                    .body(())
                    .unwrap(),
            )
        }

        async fn fetch(&self, request: Request<()>) -> Option<FetchResult> {
            self.requests.lock().unwrap().push(request);
            self.responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected fetch")
        }
    }

    fn ok(headers: &[(&str, &str)], body: &str) -> Option<FetchResult> {
        modified(200, headers, body)
    }

    fn modified(status: u16, headers: &[(&str, &str)], body: &str) -> Option<FetchResult> {
        Some(FetchResponse::Modified {
            response: response(status, headers),
            value: body.to_owned(),
        })
    }

    fn not_modified(headers: &[(&str, &str)]) -> Option<FetchResult> {
        Some(FetchResponse::NotModified {
            response: response(304, headers),
        })
    }

    fn response(status: u16, headers: &[(&str, &str)]) -> Response<()> {
        let mut builder = Response::builder().status(status);
        for (name, value) in headers {
            builder = builder.header(*name, *value);
        }
        builder.body(()).unwrap()
    }

    const FRESH: (&str, &str) = ("cache-control", "max-age=3600");
    const STALE: (&str, &str) = ("cache-control", "max-age=0");

    fn sor(responses: Vec<Option<FetchResult>>) -> HttpDataSourceOfRecord<MockFetcher> {
        HttpDataSourceOfRecord::new(MockFetcher::responding(responses))
    }

    #[tokio::test]
    async fn retrieve_returns_value_that_is_valid_while_fresh() {
        let sor = sor(vec![ok(&[FRESH], "body")]);

        let record = sor.retrieve(&1).await.unwrap();

        assert_eq!("body", record.inner());
        assert!(sor.is_valid(&1, &record).await);
        assert_eq!("http://example.com/1", sor.fetcher.requests()[0].uri());
    }

    #[test_case(&[STALE]; "max_age_zero")]
    #[test_case(&[]; "no_freshness_information")]
    #[tokio::test]
    async fn retrieve_result_is_invalid_when_not_fresh(headers: &[(&str, &str)]) {
        let sor = sor(vec![ok(headers, "body")]);

        let record = sor.retrieve(&1).await.unwrap();

        assert!(!sor.is_valid(&1, &record).await);
    }

    #[tokio::test]
    async fn retrieve_fails_when_request_cannot_be_created() {
        let sor = HttpDataSourceOfRecord::new(MockFetcher::without_requests());

        assert!(sor.retrieve(&1).await.is_none());
        assert!(sor.fetcher.requests().is_empty());
    }

    #[test_case(None; "fetch_fails")]
    #[test_case(not_modified(&[FRESH]); "not_modified_without_cached_value")]
    #[test_case(modified(503, &[FRESH], "unavailable"); "server_error_with_body")]
    #[tokio::test]
    async fn retrieve_fails_without_usable_response(result: Option<FetchResult>) {
        let sor = sor(vec![result]);

        assert!(sor.retrieve(&1).await.is_none());
    }

    #[test_case(404, &[], false; "not_found_heuristic")]
    #[test_case(405, &[], false; "method_not_allowed_heuristic")]
    #[test_case(410, &[], true; "gone_heuristic")]
    #[test_case(414, &[], false; "uri_too_long_heuristic")]
    #[test_case(501, &[], false; "not_implemented_heuristic")]
    #[test_case(404, &[FRESH], false; "explicitly_fresh_not_found")]
    #[test_case(410, &[FRESH], true; "explicitly_fresh_gone")]
    #[test_case(200, &[("cache-control", "no-store, max-age=3600")], false; "success_no_store")]
    #[test_case(404, &[("cache-control", "no-store, max-age=3600")], false; "negative_no_store")]
    #[test_case(410, &[("cache-control", "no-store, max-age=3600")], false; "gone_no_store")]
    #[test_case(428, &[FRESH], false; "precondition_required")]
    #[test_case(429, &[FRESH, ("retry-after", "60")], false; "rate_limited")]
    #[test_case(431, &[FRESH], false; "headers_too_large")]
    #[test_case(511, &[FRESH], false; "network_authentication_required")]
    #[test_case(401, &[], false; "unauthorized")]
    #[test_case(403, &[], false; "forbidden")]
    #[test_case(500, &[], false; "internal_server_error")]
    #[test_case(503, &[FRESH], false; "service_unavailable")]
    #[test_case(103, &[FRESH], false; "informational")]
    #[test_case(206, &[FRESH], false; "unsupported_partial_response")]
    #[test_case(304, &[FRESH], false; "unmatched_not_modified")]
    #[test_case(499, &[FRESH], false; "unrecognized_status")]
    #[tokio::test]
    async fn storage_eligibility_applies_to_fetch_and_revalidation(
        status: u16,
        headers: &[(&str, &str)],
        storable: bool,
    ) {
        let reply = || modified(status, headers, "response");
        let sor = sor(vec![
            reply(),
            ok(&[STALE, ("etag", "\"v1\"")], "old"),
            reply(),
        ]);
        let expected = storable.then(|| "response".to_owned());

        assert_eq!(expected, sor.retrieve(&1).await.map(HttpRecord::into_inner));
        let stale = sor.retrieve(&1).await.unwrap();
        assert_eq!(
            expected,
            sor.retrieve_with_hint(&1, &stale)
                .await
                .map(HttpRecord::into_inner)
        );
    }

    #[tokio::test]
    async fn non_storable_not_modified_response_is_not_refreshed() {
        let sor = sor(vec![
            ok(&[STALE, ("etag", "\"v1\"")], "body"),
            not_modified(&[("cache-control", "no-store"), ("etag", "\"v1\"")]),
        ]);
        let stale = sor.retrieve(&1).await.unwrap();

        assert!(sor.retrieve_with_hint(&1, &stale).await.is_none());
    }

    #[test_case(404; "eventually_consistent_not_found")]
    #[test_case(429; "rate_limited")]
    #[tokio::test]
    async fn rejected_negative_does_not_replace_cached_value_or_prevent_recovery(status: u16) {
        let sor = sor(vec![
            ok(&[STALE, ("etag", "\"v1\"")], "old"),
            modified(status, &[FRESH, ("retry-after", "60")], "negative response"),
            ok(&[FRESH], "new"),
        ]);
        let cache = PullHydrator::new(MemoryStore::new(), sor);

        assert!(matches!(
            cache.get(&1).await,
            Some(CacheLookupSuccess::Miss(record)) if record.inner() == "old"
        ));
        assert!(matches!(
            cache.get(&1).await,
            Some(CacheLookupSuccess::Stale(record)) if record.inner() == "old"
        ));
        assert!(matches!(
            cache.get(&1).await,
            Some(CacheLookupSuccess::Refresh(record)) if record.inner() == "new"
        ));
        assert!(matches!(
            cache.get(&1).await,
            Some(CacheLookupSuccess::Hit(record)) if record.inner() == "new"
        ));
    }

    #[tokio::test]
    async fn hint_that_is_still_fresh_skips_the_server() {
        let sor = sor(vec![ok(&[FRESH], "body")]);
        let record = sor.retrieve(&1).await.unwrap();

        let result = sor.retrieve_with_hint(&1, &record).await.unwrap();

        assert_eq!("body", result.inner());
        assert_eq!(1, sor.fetcher.requests().len());
    }

    #[test_case(200, "etag", "\"v1\"", "if-none-match"; "etag")]
    #[test_case(200, "last-modified", "Wed, 21 Oct 2015 07:28:00 GMT", "if-modified-since"; "last_modified")]
    #[test_case(410, "etag", "\"v1\"", "if-none-match"; "gone")]
    #[tokio::test]
    async fn stale_hint_revalidates_and_reuses_value_on_not_modified(
        status: u16,
        validator: &str,
        validator_value: &str,
        conditional_header: &str,
    ) {
        let sor = sor(vec![
            modified(status, &[STALE, (validator, validator_value)], "body"),
            not_modified(&[FRESH, (validator, validator_value)]),
        ]);
        let stale = sor.retrieve(&1).await.unwrap();
        assert!(!sor.is_valid(&1, &stale).await);

        let refreshed = sor.retrieve_with_hint(&1, &stale).await.unwrap();

        let requests = sor.fetcher.requests();
        assert_eq!(2, requests.len());
        assert_eq!(validator_value, requests[1].headers()[conditional_header]);
        assert_eq!("body", refreshed.inner());
        assert!(sor.is_valid(&1, &refreshed).await);
    }

    #[tokio::test]
    async fn stale_hint_replaces_value_when_modified() {
        let sor = sor(vec![
            ok(&[STALE, ("etag", "\"v1\"")], "old"),
            ok(&[FRESH, ("etag", "\"v2\"")], "new"),
        ]);
        let stale = sor.retrieve(&1).await.unwrap();

        let refreshed = sor.retrieve_with_hint(&1, &stale).await.unwrap();

        assert_eq!("new", refreshed.inner());
        assert!(sor.is_valid(&1, &refreshed).await);
    }

    #[test_case(None; "fetch_fails")]
    #[test_case(not_modified(&[FRESH, ("etag", "\"different\"")]); "unmatched_not_modified")]
    #[test_case(modified(304, &[FRESH, ("etag", "\"different\"")], "unexpected body"); "modified_variant_with_304")]
    #[test_case(Some(FetchResponse::NotModified { response: response(200, &[FRESH]) }); "not_modified_variant_with_200")]
    #[test_case(modified(500, &[FRESH], "error page"); "server_error_with_body")]
    #[tokio::test]
    async fn stale_hint_fails_without_usable_response(result: Option<FetchResult>) {
        let sor = sor(vec![ok(&[STALE, ("etag", "\"v1\"")], "old"), result]);
        let stale = sor.retrieve(&1).await.unwrap();

        assert!(sor.retrieve_with_hint(&1, &stale).await.is_none());
    }

    #[tokio::test]
    async fn hint_for_a_different_resource_is_fetched_unconditionally() {
        let sor = sor(vec![
            ok(&[FRESH, ("etag", "\"v1\"")], "one"),
            ok(&[FRESH], "two"),
        ]);
        let record_for_one = sor.retrieve(&1).await.unwrap();

        let result = sor.retrieve_with_hint(&2, &record_for_one).await.unwrap();

        let requests = sor.fetcher.requests();
        assert_eq!("http://example.com/2", requests[1].uri());
        assert!(!requests[1].headers().contains_key("if-none-match"));
        assert_eq!("two", result.inner());
    }

    #[tokio::test]
    async fn hint_fails_when_request_cannot_be_created() {
        let record = sor(vec![ok(&[FRESH], "body")]).retrieve(&1).await.unwrap();
        let sor = HttpDataSourceOfRecord::new(MockFetcher::without_requests());

        assert!(sor.retrieve_with_hint(&1, &record).await.is_none());
    }

    #[tokio::test]
    async fn custom_cache_options_change_storage_eligibility() {
        let headers = [("cache-control", "private, max-age=3600")];
        let default_options = sor(vec![ok(&headers, "body")]);
        let shared_cache = HttpDataSourceOfRecord::new_with_custom_cache_options(
            MockFetcher::responding(vec![ok(&headers, "body")]),
            CacheOptions {
                shared: true,
                ..DEFAULT_CACHE_OPTIONS
            },
        );

        let private_record = default_options.retrieve(&1).await.unwrap();
        assert!(default_options.is_valid(&1, &private_record).await);
        assert!(shared_cache.retrieve(&1).await.is_none());
    }

    #[tokio::test]
    async fn record_survives_serialization_and_stays_revalidatable() {
        let sor = sor(vec![
            ok(&[STALE, ("etag", "\"v1\"")], "body"),
            not_modified(&[FRESH, ("etag", "\"v1\"")]),
        ]);
        let record = sor.retrieve(&1).await.unwrap();

        let json = serde_json::to_string(&record).unwrap();
        let restored: HttpRecord<String> = serde_json::from_str(&json).unwrap();

        assert_eq!("body", restored.inner());
        let refreshed = sor.retrieve_with_hint(&1, &restored).await.unwrap();
        assert_eq!(
            "\"v1\"",
            sor.fetcher.requests()[1].headers()["if-none-match"]
        );
        assert_eq!("body", refreshed.into_inner());
    }
}
