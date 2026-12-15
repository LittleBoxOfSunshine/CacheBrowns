pub mod concurrent;
pub mod http;
pub mod pub_sub;
pub mod ttl;

use std::{borrow::Borrow, future::Future};

/// The [`SourceOfRecord`] represents the real location of the data and the semantics of when it is
/// considered valid or invalid. It is the "source of truth" for the cache to fetch accurate state
/// from.
///
/// It is the key trait for decoupling the application logic from the general purpose strategy
/// implementations. Implementations can be composed to reuse and customize common implementations.
#[trait_variant::make(Send + Sync)]
pub trait SourceOfRecord {
    type Key: Clone + Send + Sync;
    type Value: Clone + Send + Sync;

    /// Fetch the data from the source of record. This may or may not be a remote call.
    async fn retrieve<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) -> Option<Self::Value>;

    /// Accepts current value if one exists in case it can be used for optimized load
    /// ex. If building an HTTP cache, and you receive a 304 response, replay the current value
    async fn retrieve_with_hint<Q: Borrow<Self::Key> + Sync, V: Borrow<Self::Value> + Sync>(
        &self,
        key: &Q,
        _current_value: &V,
    ) -> Option<Self::Value> {
        // Provide pass-through implementation for implementations with no current-value based optimization.
        async { self.retrieve(key).await }
    }

    /// Batched version of [`SourceOfRecord::retrieve`]. Retrieves records in as few batches as
    /// possible. Some sources can fetch many records at once, informing the source up front that
    /// multiple records are required allows for potential optimization.
    ///
    /// The outer future prepares batches; source I/O belongs in the returned futures. Consumers
    /// may execute batches sequentially and drop unstarted batches on cancellation. Results are
    /// keyed, not positional, and unavailable records may be omitted. Each batch future represents
    /// one source call for concurrency limiting. Returned iterators and futures must be `Send`
    /// so background hydrators can execute them.
    async fn batch_retrieve<I>(
        &self,
        keys: I,
    ) -> impl Iterator<
        Item = impl Future<Output = impl Iterator<Item = (Self::Key, Option<Self::Value>)> + Send>
               + Send,
    > + Send
    where
        I: Iterator<Item = Self::Key> + Send + Sync,
        Self: Sized,
    {
        let self_ref = self;
        async move {
            keys.map(move |k| async move {
                let value = self_ref.retrieve(&k).await;
                let vec = vec![(k, value)];
                vec.into_iter()
            })
        }
    }

    /// Batched version of [`SourceOfRecord::retrieve_with_hint`]. Retrieves records in as few batches as
    /// possible. Some sources can fetch many records at once, informing the source up front that
    /// multiple records are required allows for potential optimization.
    ///
    /// Execution and result semantics match [`SourceOfRecord::batch_retrieve`].
    async fn batch_retrieve_with_hint<I>(
        &self,
        keys_with_hints: I,
    ) -> impl Iterator<
        Item = impl Future<Output = impl Iterator<Item = (Self::Key, Option<Self::Value>)> + Send>
               + Send,
    > + Send
    where
        I: Iterator<Item = (Self::Key, Self::Value)> + Send + Sync,
        Self: Sized,
    {
        let self_ref = self;
        async move {
            keys_with_hints.map(move |(k, v)| async move {
                let value = self_ref.retrieve_with_hint(&k, &v).await;
                let vec = vec![(k, value)];
                vec.into_iter()
            })
        }
    }

    /// Determines data is valid and fresh. This is a function of the [`SourceOfRecord`] because
    /// only the creator of the data knows how to evaluate it. Other aspects of the cache only need
    /// the question answered, they don't need to know how it's answered.
    ///
    /// For more complex cases like HTTP, this relationship is more clear. HTTP cached data could
    /// be valid off an ETAG or a timestamp. This concept is obviously a concern of the HTTP section
    /// of the code, and therefor of the [`SourceOfRecord`] rather than being a concern of other
    /// traits.
    async fn is_valid(&self, key: &Self::Key, value: &Self::Value) -> bool;
}

#[cfg(test)]
pub mod test_helpers {
    use mockall::automock;

    use super::*;

    pub struct Sor {}

    #[automock]
    impl Sor {
        pub fn retrieve(&self, _key: &i32) -> Option<i32> {
            unimplemented!()
        }

        pub fn retrieve_with_hint(&self, _key: &i32, _current_value: &i32) -> Option<i32> {
            unimplemented!()
        }

        pub fn is_valid(&self, _key: &i32, _value: &i32) -> bool {
            unimplemented!()
        }

        pub fn batch_retrieve(&self, _keys: Vec<i32>) -> Vec<Vec<(i32, Option<i32>)>> {
            unimplemented!()
        }

        pub fn batch_retrieve_with_hint(
            &self,
            _hints: Vec<(i32, i32)>,
        ) -> Vec<Vec<(i32, Option<i32>)>> {
            unimplemented!()
        }
    }

    pub struct BatchSorWrapper(pub MockSor);

    impl SourceOfRecord for BatchSorWrapper {
        type Key = i32;
        type Value = i32;

        async fn retrieve<Q: Borrow<i32> + Sync>(&self, key: &Q) -> Option<i32> {
            self.0.retrieve(key.borrow())
        }

        async fn batch_retrieve<I>(
            &self,
            keys: I,
        ) -> impl Iterator<
            Item = impl Future<Output = impl Iterator<Item = (i32, Option<i32>)> + Send> + Send,
        > + Send
        where
            I: Iterator<Item = i32> + Send + Sync,
        {
            self.0
                .batch_retrieve(keys.collect())
                .into_iter()
                .map(|batch| async move { batch.into_iter() })
        }

        async fn batch_retrieve_with_hint<I>(
            &self,
            hints: I,
        ) -> impl Iterator<
            Item = impl Future<Output = impl Iterator<Item = (i32, Option<i32>)> + Send> + Send,
        > + Send
        where
            I: Iterator<Item = (i32, i32)> + Send + Sync,
        {
            self.0
                .batch_retrieve_with_hint(hints.collect())
                .into_iter()
                .map(|batch| async move { batch.into_iter() })
        }

        async fn is_valid(&self, key: &i32, value: &i32) -> bool {
            self.0.is_valid(key, value)
        }
    }

    pub struct MockSorWrapper {
        inner: MockSor,
    }

    impl MockSorWrapper {
        pub fn new(inner: MockSor) -> Self {
            Self { inner }
        }
    }

    impl SourceOfRecord for MockSorWrapper {
        type Key = i32;
        type Value = i32;

        async fn retrieve<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) -> Option<Self::Value> {
            self.inner.retrieve(key.borrow())
        }

        async fn retrieve_with_hint<Q: Borrow<Self::Key> + Sync, V: Borrow<Self::Value> + Sync>(
            &self,
            key: &Q,
            value: &V,
        ) -> Option<Self::Value> {
            self.inner.retrieve_with_hint(key.borrow(), value.borrow())
        }

        async fn is_valid(&self, key: &Self::Key, value: &Self::Value) -> bool {
            self.inner.is_valid(key, value)
        }
    }
}
