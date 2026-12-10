use std::{
    borrow::Borrow,
    collections::HashMap,
    fmt::Debug,
    fs,
    fs::File,
    hash::Hash,
    io::{BufReader, BufWriter, Error, ErrorKind, Write},
    path::{Path, PathBuf},
    vec,
};

use itertools::Itertools;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

// TODO: Support the notion of versioning?
use crate::{CacheBrownsResult, store::Store};

/// Stores each element in a unique file, serialized. A single directory is used to represent the
/// store. No other files are permitted to be co-located in the directory. Violating this requirement
/// at startup, or at any other point during its lifetime may lead to undefined behavior.
///
/// An index of key to path mappings is held in memory. This index is rebuilt from existing data on
/// startup by iterating over the files in the directory. Individual records that cannot be read or
/// deserialized are omitted from the index, and their paths are returned to the caller. Their files
/// are not deleted. Directory creation or enumeration failures abort construction: an incomplete
/// scan could hide existing keys and allow later writes to create duplicate records.
///
/// Failed deletions retain their index entries for a later retry; already missing files count as
/// successfully deleted. Flush attempts every indexed key even when some deletions fail.
///
/// Before using, *strongly consider* using [`DiscreteFileStoreVolatile`] instead. Do you really
/// *need* this cache to rehydrate without hitting the source of record? Is the cost high when weighed
/// against the frequency of cold starts? Using the Non-Volatile variant prevents using restarts to
/// clear corruption. Additionally, the application must consider N vs N+1 schema issues when
/// downgrading or upgrading the executable.
pub struct DiscreteFileStoreNonVolatile<Key, Value, Serde>
where
    Key: Clone + Eq + Hash + Serialize + for<'a> Deserialize<'a> + Debug,
    Value: Serialize + for<'a> Deserialize<'a>,
    Serde: DiscreteFileSerializerDeserializer<Value>,
{
    cache_directory: PathBuf,
    index: HashMap<Key, PathBuf>,
    phantom_serde: std::marker::PhantomData<Serde>,
    phantom_value: std::marker::PhantomData<Value>,
}

impl<Key, Value, Serde> DiscreteFileStoreNonVolatile<Key, Record<Key, Value>, Serde>
where
    Key: Clone + Eq + Hash + Serialize + for<'a> Deserialize<'a> + Debug,
    Value: Clone + Serialize + for<'a> Deserialize<'a>,
    Serde: DiscreteFileSerializerDeserializer<Record<Key, Value>> + Send,
{
    /// Reopens the store, returning paths of individual records that could not be loaded.
    ///
    /// # Errors
    ///
    /// Returns an error if the directory cannot be created or completely enumerated, or if multiple
    /// readable records have the same key. No store is returned on failure, and existing files are
    /// left unchanged. Enumeration stops at the first entry error; callers can retry construction
    /// after resolving the failure or explicitly choose another cache.
    pub fn new<P: Into<PathBuf>>(
        cache_directory: P,
    ) -> Result<(Self, impl Iterator<Item = PathBuf>), Error> {
        Self::new_with_read_dir(cache_directory.into(), |directory| {
            fs::read_dir(directory)
                .map(|entries| entries.map(|entry| entry.map(|entry| entry.path())))
        })
    }

    fn new_with_read_dir<I>(
        cache_directory: PathBuf,
        read_dir: impl FnOnce(&Path) -> Result<I, Error>,
    ) -> Result<(Self, vec::IntoIter<PathBuf>), Error>
    where
        I: IntoIterator<Item = Result<PathBuf, Error>>,
    {
        let mut store = Self {
            cache_directory,
            index: HashMap::new(),
            phantom_serde: Default::default(),
            phantom_value: Default::default(),
        };
        fs::create_dir_all(store.cache_directory.as_path())?;
        let mut failures = Vec::new();

        for path in read_dir(store.cache_directory.as_path())? {
            let path = path?;

            match read_record::<Serde, Record<Key, Value>>(&path) {
                Ok(Some(record)) => {
                    if store.index.insert(record.key.clone(), path).is_some() {
                        return Err(Error::new(
                            ErrorKind::InvalidData,
                            format!("Duplicate key {:?}", record.key),
                        ));
                    }
                }
                result => {
                    let error = match result {
                        Err(error) => error,
                        Ok(None) => Box::new(Error::new(
                            ErrorKind::NotFound,
                            "record disappeared during recovery",
                        )),
                        Ok(Some(_)) => unreachable!(),
                    };
                    crate::report_error(
                        &format!("discrete_files.recover {}", path.display()),
                        error.as_ref(),
                    );
                    failures.push(path);
                }
            }
        }

        Ok((store, failures.into_iter()))
    }
}

impl<Key, Value, Serde> Store for DiscreteFileStoreNonVolatile<Key, Record<Key, Value>, Serde>
where
    Key: Clone + Eq + Hash + Serialize + for<'a> Deserialize<'a> + Debug + Send + Sync,
    Value: Clone + Serialize + for<'a> Deserialize<'a> + Send + Sync,
    Serde: DiscreteFileSerializerDeserializer<Record<Key, Value>> + Send + Sync,
{
    type Key = Key;
    type Value = Value;
    type KeyIterator = vec::IntoIter<Key>;
    type FlushResultIterator = vec::IntoIter<CacheBrownsResult<Key>>;

    async fn get<Q: Borrow<Key> + Sync>(&self, key: &Q) -> Option<Self::Value> {
        crate::legacy_lookup(self.try_get(key).await, "discrete_files.get")
    }

    async fn try_get<Q: Borrow<Key> + Sync>(&self, key: &Q) -> CacheBrownsResult<Option<Value>> {
        self.try_peek(key).await
    }

    async fn poke<Q: Borrow<Self::Key> + Sync>(&self, _key: &Q) {}

    async fn peek<Q: Borrow<Key> + Sync>(&self, key: &Q) -> Option<Value> {
        crate::legacy_lookup(self.try_peek(key).await, "discrete_files.peek")
    }

    async fn try_peek<Q: Borrow<Key> + Sync>(&self, key: &Q) -> CacheBrownsResult<Option<Value>> {
        if let Some(path) = self.index.get(key.borrow()) {
            return Ok(read_record::<Serde, Record<Key, Value>>(path)?.map(|record| record.value));
        }

        Ok(None)
    }

    async fn put(&mut self, key: Self::Key, value: Self::Value) -> CacheBrownsResult<()> {
        let path = get_or_create_index_entry(&self.cache_directory, &mut self.index, key.clone());
        put::<Serde, Record<Key, Value>>(path, Record { key, value })
    }

    async fn update(&mut self, key: Self::Key, value: Self::Value) -> CacheBrownsResult<()> {
        if self.contains(&key).await {
            return self.put(key, value).await;
        }

        Ok(())
    }

    async fn delete<Q: Borrow<Self::Key> + Sync>(
        &mut self,
        key: &Q,
    ) -> CacheBrownsResult<Option<Key>> {
        delete::<Key>(&mut self.index, key.borrow())
    }

    async fn take<Q: Borrow<Self::Key> + Sync>(
        &mut self,
        key: &Q,
    ) -> CacheBrownsResult<Option<(Self::Key, Self::Value)>> {
        Ok(
            take::<Serde, Key, Record<Key, Value>>(&mut self.index, key.borrow())?
                .map(|(k, v)| (k, v.value)),
        )
    }

    async fn flush(&mut self) -> Self::FlushResultIterator {
        flush::<Key>(&mut self.index)
    }

    // noinspection DuplicatedCode
    async fn keys(&self) -> Self::KeyIterator {
        self.index.keys().cloned().collect_vec().into_iter()
    }

    async fn contains<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) -> bool {
        self.index.contains_key(key.borrow())
    }
}

/// Stores each element in a unique file, serialized. A single directory is used to represent the
/// store. No other files are permitted to be co-located in the directory. Violating this requirement
/// post-startup may lead to undefined behavior. The volatile variant attempts to clear the target
/// directory when it is created, which is a fallible operation.
///
/// [`DiscreteFileStoreVolatile`] also purges files when dropped, reporting failures on a best-effort
/// basis. Use [`Self::clear`] to handle cleanup errors explicitly. The purge during construction
/// handles orphaned data from a previous unexpected exit.
///
/// An index of key to path mappings is held in memory.
/// Failed deletions retain their index entries for a later retry; already missing files count as
/// successfully deleted. Flush attempts every indexed key even when some deletions fail.
///
/// This variant is generally preferred over [`DiscreteFileStoreNonVolatile`] as it is easier to
/// work with and safer during executable lifecycle events, upgrades, and downgrades. By definition,
/// it's safe to purge a cache (it's not the source of truth).
pub struct DiscreteFileStoreVolatile<Key, Value, Serde>
where
    Key: Clone + Eq + Hash + Serialize + for<'a> Deserialize<'a> + Debug,
    Value: Serialize + for<'a> Deserialize<'a>,
    Serde: DiscreteFileSerializerDeserializer<Value>,
{
    cache_directory: PathBuf,
    index: HashMap<Key, PathBuf>,
    phantom_serde: std::marker::PhantomData<Serde>,
    phantom_value: std::marker::PhantomData<Value>,
}

impl<Key, Value, Serde> DiscreteFileStoreVolatile<Key, Value, Serde>
where
    Key: Clone + Eq + Hash + Serialize + for<'a> Deserialize<'a> + Debug,
    Value: Serialize + for<'a> Deserialize<'a>,
    Serde: DiscreteFileSerializerDeserializer<Value>,
{
    /// When created, the [`DiscreteFileStoreVolatile`] will check the target directory to ensure it
    /// exists and is empty. If the target exists and has other files, it will attempt to purge them.
    /// If the files cannot be deleted, construction fails to protect the validity of the cache.
    /// If the target directory does not exist, it will be automatically created.
    pub fn new<P: Into<PathBuf>>(cache_directory: P) -> Result<Self, Error> {
        let cache_directory = cache_directory.into();
        remove_directory(cache_directory.as_path())?;
        fs::create_dir_all(cache_directory.as_path())?;

        Ok(Self {
            cache_directory,
            index: HashMap::new(),
            phantom_serde: Default::default(),
            phantom_value: Default::default(),
        })
    }

    /// Removes all files, then recreates the empty cache directory for continued use.
    ///
    /// If removal fails, the index is retained so cleanup can be retried. Directory removal may
    /// partially succeed; reads of files already removed return `Ok(None)`. If recreation fails,
    /// the index is empty and the error is returned; calling `clear` again retries recreation.
    pub fn clear(&mut self) -> CacheBrownsResult<()> {
        remove_directory(&self.cache_directory)?;
        self.index.clear();
        fs::create_dir_all(&self.cache_directory)?;
        Ok(())
    }
}

impl<Key, Value, Serde> Drop for DiscreteFileStoreVolatile<Key, Value, Serde>
where
    Key: Clone + Eq + Hash + Serialize + for<'a> Deserialize<'a> + Debug,
    Value: Serialize + for<'a> Deserialize<'a>,
    Serde: DiscreteFileSerializerDeserializer<Value>,
{
    fn drop(&mut self) {
        if let Err(error) = remove_directory(self.cache_directory.as_path()) {
            crate::report_error("discrete_files.drop", &error);
        }
    }
}

impl<Key, Value, Serde> Store for DiscreteFileStoreVolatile<Key, Value, Serde>
where
    Key: Clone + Eq + Hash + Serialize + for<'a> Deserialize<'a> + Debug + Send + Sync,
    Value: Clone + Serialize + for<'a> Deserialize<'a> + Send + Sync,
    Serde: DiscreteFileSerializerDeserializer<Value> + Send + Sync,
{
    type Key = Key;
    type Value = Value;
    type KeyIterator = vec::IntoIter<Key>;
    type FlushResultIterator = vec::IntoIter<CacheBrownsResult<Key>>;

    async fn get<Q: Borrow<Key> + Sync>(&self, key: &Q) -> Option<Self::Value> {
        crate::legacy_lookup(self.try_get(key).await, "discrete_files.get")
    }

    async fn try_get<Q: Borrow<Key> + Sync>(&self, key: &Q) -> CacheBrownsResult<Option<Value>> {
        self.try_peek(key).await
    }

    async fn poke<Q: Borrow<Self::Key> + Sync>(&self, _key: &Q) {}

    async fn peek<Q: Borrow<Key> + Sync>(&self, key: &Q) -> Option<Value> {
        crate::legacy_lookup(self.try_peek(key).await, "discrete_files.peek")
    }

    async fn try_peek<Q: Borrow<Key> + Sync>(&self, key: &Q) -> CacheBrownsResult<Option<Value>> {
        if let Some(path) = self.index.get(key.borrow()) {
            return read_record::<Serde, Value>(path);
        }

        Ok(None)
    }

    async fn put(&mut self, key: Self::Key, value: Self::Value) -> CacheBrownsResult<()> {
        let path = get_or_create_index_entry(&self.cache_directory, &mut self.index, key);
        put::<Serde, Value>(path, value)
    }

    async fn update(&mut self, key: Self::Key, value: Self::Value) -> CacheBrownsResult<()> {
        if self.contains(&key).await {
            return self.put(key, value).await;
        }

        Ok(())
    }

    async fn delete<Q: Borrow<Self::Key> + Sync>(
        &mut self,
        key: &Q,
    ) -> CacheBrownsResult<Option<Key>> {
        delete::<Key>(&mut self.index, key.borrow())
    }

    async fn take<Q: Borrow<Self::Key> + Sync>(
        &mut self,
        key: &Q,
    ) -> CacheBrownsResult<Option<(Self::Key, Self::Value)>> {
        take::<Serde, Key, Value>(&mut self.index, key.borrow())
    }

    async fn flush(&mut self) -> Self::FlushResultIterator {
        flush::<Key>(&mut self.index)
    }

    async fn keys(&self) -> Self::KeyIterator {
        self.index.keys().cloned().collect_vec().into_iter()
    }

    async fn contains<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) -> bool {
        self.index.contains_key(key.borrow())
    }
}

// Shared implementation of fallible reads.
fn read_record<Serde, Value>(path: &Path) -> CacheBrownsResult<Option<Value>>
where
    Value: Clone + Serialize + for<'a> Deserialize<'a>,
    Serde: DiscreteFileSerializerDeserializer<Value> + Send,
{
    match File::open(path) {
        Ok(file) => Serde::deserialize_result(BufReader::new(file)).map(Some),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(Box::new(error)),
    }
}

// Shared implementation of put
fn put<Serde, Value>(path: PathBuf, value: Value) -> CacheBrownsResult<()>
where
    Value: Serialize + for<'a> Deserialize<'a>,
    Serde: DiscreteFileSerializerDeserializer<Value>,
{
    match File::create(path) {
        Ok(file) => Serde::serialize(BufWriter::new(file), &value),
        Err(e) => Err(Box::new(e)),
    }
}

// Shared implementation of delete
fn delete<Key>(index: &mut HashMap<Key, PathBuf>, key: &Key) -> CacheBrownsResult<Option<Key>>
where
    Key: Eq + Hash,
{
    if let Some(path) = index.get(key) {
        remove_file(path)?;
        return Ok(index.remove_entry(key).map(|(key, _)| key));
    }

    Ok(None)
}

fn take<Serde, Key, Value>(
    index: &mut HashMap<Key, PathBuf>,
    key: &Key,
) -> CacheBrownsResult<Option<(Key, Value)>>
where
    Key: Eq + Hash,
    Value: Clone + Serialize + for<'a> Deserialize<'a>,
    Serde: DiscreteFileSerializerDeserializer<Value> + Send,
{
    // Checking index an extra time is way faster than going to disk.
    if let Some(path) = index.get(key)
        && let Some(value) = read_record::<Serde, Value>(path)?
        && let Some(key) = delete(index, key)?
    {
        return Ok(Some((key, value)));
    }

    Ok(None)
}

// Shared implementation of flush
fn flush<Key>(index: &mut HashMap<Key, PathBuf>) -> vec::IntoIter<CacheBrownsResult<Key>>
where
    Key: Clone + Eq + Hash,
{
    let keys = index.keys().cloned().collect_vec();
    keys.into_iter()
        .map(|key| delete(index, &key).map(|_| key))
        .collect_vec()
        .into_iter()
}

fn remove_file(path: &Path) -> Result<(), Error> {
    match fs::remove_file(path) {
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

fn remove_directory(path: &Path) -> Result<(), Error> {
    match fs::remove_dir_all(path) {
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

// Shared implementation, sub-step of put operations.
fn get_or_create_index_entry<Key>(
    cache_directory: &Path,
    index: &mut HashMap<Key, PathBuf>,
    key: Key,
) -> PathBuf
where
    Key: Eq + Hash,
{
    index
        .entry(key)
        .or_insert_with(|| -> PathBuf {
            let mut path = PathBuf::new();
            path.push(cache_directory);
            path.push(Uuid::new_v4().hyphenated().to_string());
            path
        })
        .clone()
}

// Wraps user data for serialization purposes
#[derive(Serialize, Deserialize, Clone)]
struct Record<Key, Value> {
    pub key: Key,
    pub value: Value,
}

/// A universal Serialize / Deserialize contract. While Serde provides traits for serializing and
/// deserializing data, there is no generic notion of how the actual Serializers and Deserializers
/// should be used. This allows any implementation to be plugged in.
///
/// Buffered reads are used because if you are writing to disk either:
///
/// 1. You are working with large data.
/// 2. You are just persisting, but everything is small and performance is fine anyway. By
///    nature of having selected discrete files you expect a fair amount of I/O sys-calls.
pub trait DiscreteFileSerializerDeserializer<Value>
where
    for<'a> Value: Serialize + Deserialize<'a>,
{
    /// Writes and explicitly flushes the buffer before reporting success. This does not require
    /// syncing the file to durable storage.
    fn serialize(buffered_writer: BufWriter<File>, value: &Value) -> CacheBrownsResult<()>;

    fn deserialize(buffered_reader: BufReader<File>) -> Option<Value>;

    /// Deserializes a value without discarding errors. Legacy implementations that only provide
    /// `deserialize` remain compatible, but can only report a generic invalid-data error.
    fn deserialize_result(buffered_reader: BufReader<File>) -> CacheBrownsResult<Value> {
        Self::deserialize(buffered_reader).ok_or_else(|| {
            Box::new(Error::new(
                ErrorKind::InvalidData,
                "record deserialization failed",
            )) as Box<dyn std::error::Error + Send + Sync>
        })
    }
}

/// Implements serde
pub struct JsonDiscreteFileSerializerDeserializer<Value>
where
    for<'a> Value: Serialize + Deserialize<'a>,
{
    phantom: std::marker::PhantomData<Value>,
}

impl<Value> DiscreteFileSerializerDeserializer<Value>
    for JsonDiscreteFileSerializerDeserializer<Value>
where
    for<'a> Value: Serialize + Deserialize<'a>,
{
    fn serialize(mut buffered_writer: BufWriter<File>, value: &Value) -> CacheBrownsResult<()> {
        serde_json::to_writer(&mut buffered_writer, value)?;
        buffered_writer.flush()?;
        Ok(())
    }

    fn deserialize(buffered_reader: BufReader<File>) -> Option<Value> {
        crate::legacy_lookup(
            Self::deserialize_result(buffered_reader).map(Some),
            "discrete_files.json.deserialize",
        )
    }

    fn deserialize_result(buffered_reader: BufReader<File>) -> CacheBrownsResult<Value> {
        Ok(serde_json::from_reader(buffered_reader)?)
    }
}

/// Uses bincode's standard configuration for binary serialization.
pub struct BincodeDiscreteFileSerializerDeserializer<Value>
where
    for<'a> Value: Serialize + Deserialize<'a>,
{
    phantom: std::marker::PhantomData<Value>,
}

impl<Value> DiscreteFileSerializerDeserializer<Value>
    for BincodeDiscreteFileSerializerDeserializer<Value>
where
    for<'a> Value: Serialize + Deserialize<'a>,
{
    fn serialize(mut buffered_writer: BufWriter<File>, value: &Value) -> CacheBrownsResult<()> {
        bincode::serde::encode_into_std_write(
            value,
            &mut buffered_writer,
            bincode::config::standard(),
        )?;
        buffered_writer.flush()?;
        Ok(())
    }

    fn deserialize(buffered_reader: BufReader<File>) -> Option<Value> {
        crate::legacy_lookup(
            Self::deserialize_result(buffered_reader).map(Some),
            "discrete_files.bincode.deserialize",
        )
    }

    fn deserialize_result(mut buffered_reader: BufReader<File>) -> CacheBrownsResult<Value> {
        Ok(bincode::serde::decode_from_std_read(
            &mut buffered_reader,
            bincode::config::standard(),
        )?)
    }
}

pub type DiscreteFileStoreNonVolatileBincode<Key, Value> =
    DiscreteFileStoreNonVolatile<Key, Value, BincodeDiscreteFileSerializerDeserializer<Value>>;
pub type DiscreteFileStoreVolatileBincode<Key, Value> =
    DiscreteFileStoreVolatile<Key, Value, BincodeDiscreteFileSerializerDeserializer<Value>>;
pub type DiscreteFileStoreNonVolatileJson<Key, Value> =
    DiscreteFileStoreNonVolatile<Key, Value, JsonDiscreteFileSerializerDeserializer<Value>>;
pub type DiscreteFileStoreVolatileJson<Key, Value> =
    DiscreteFileStoreVolatile<Key, Value, JsonDiscreteFileSerializerDeserializer<Value>>;

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeSet,
        fs,
        fs::File,
        future::Future,
        io::{Error, ErrorKind, Write},
        path::PathBuf,
    };

    use serde::{Deserialize, Serialize};
    use tempdir::TempDir;

    use crate::store::{
        Store,
        discrete_files::{
            DiscreteFileStoreNonVolatile, DiscreteFileStoreNonVolatileBincode,
            DiscreteFileStoreNonVolatileJson, DiscreteFileStoreVolatileBincode,
            DiscreteFileStoreVolatileJson, JsonDiscreteFileSerializerDeserializer, Record,
        },
    };

    const VALID_DATA1_KEY: u32 = 42;
    const VALID_DATA2_KEY: u32 = 43;
    const VALID_DATA1: &str = "{\"key\": 42, \"value\": 42}";
    const VALID_DATA2: &str = "{\"key\": 43, \"value\": 42}";

    #[tokio::test]
    async fn tiered_lru_cache_reopens_disk_promotes_and_flushes_all_tiers() {
        use std::{borrow::Borrow, num::NonZeroUsize};

        use crate::{
            hydration::{CacheLookupSuccess, Hydrator, pull::PullHydrator},
            source_of_record::SourceOfRecord,
            store::{
                memory::MemoryStore,
                replacement::lru::LruReplacement,
                tiered::{RippleMode, TieredStore},
            },
        };

        struct Offline;

        impl SourceOfRecord for Offline {
            type Key = u32;
            type Value = u32;

            async fn retrieve<Q: Borrow<u32> + Sync>(&self, _key: &Q) -> Option<u32> {
                panic!("persisted records must not require upstream retrieval");
            }

            async fn is_valid(&self, _key: &u32, _value: &u32) -> bool {
                true
            }
        }

        let dir = TempDir::new("tiered-cache").unwrap();
        {
            let (disk, failures) =
                DiscreteFileStoreNonVolatileBincode::<u32, Record<u32, u32>>::new(dir.path())
                    .unwrap();
            assert_eq!(0, failures.count());
            let upper = LruReplacement::new(NonZeroUsize::new(1).unwrap(), MemoryStore::new())
                .await
                .unwrap();
            let mut store = TieredStore::new(RippleMode::Unified, upper).tier(disk);
            store.put(1, 10).await.unwrap();
            store.put(2, 20).await.unwrap();
            assert_eq!(Some(10), store.get(&1).await);
            assert_eq!(Some(20), store.get(&2).await);
        }
        let (disk, failures) =
            DiscreteFileStoreNonVolatileBincode::<u32, Record<u32, u32>>::new(dir.path()).unwrap();
        assert_eq!(0, failures.count());
        let upper = LruReplacement::new(NonZeroUsize::new(1).unwrap(), MemoryStore::new())
            .await
            .unwrap();
        let store = TieredStore::new(RippleMode::Unified, upper).tier(disk);
        let hydrator = PullHydrator::new(store, Offline);
        assert_eq!(Some(CacheLookupSuccess::Hit(10)), hydrator.get(&1).await);
        assert_eq!(Some(CacheLookupSuccess::Hit(20)), hydrator.get(&2).await);
        hydrator.stop_tracking(&1).await.unwrap();
        let flushed: BTreeSet<_> = hydrator.flush().await.map(Result::unwrap).collect();
        assert_eq!(BTreeSet::from([2]), flushed);
        drop(hydrator);
        let (disk, failures) =
            DiscreteFileStoreNonVolatileBincode::<u32, Record<u32, u32>>::new(dir.path()).unwrap();
        assert_eq!(0, failures.count());
        assert_eq!(0, disk.keys().await.count());
        assert_eq!(0, fs::read_dir(dir.path()).unwrap().count());
    }

    async fn validate_against_volatile<
        F: Fn(DiscreteFileStoreVolatileJson<u32, u32>, TempDir) -> Fut,
        Fut: Future<Output = ()>,
    >(
        f: F,
    ) {
        let (store, dir) = empty_volatile_store();
        f(store, dir).await;
    }

    async fn validate_against_non_volatile<
        F: Fn(DiscreteFileStoreNonVolatileJson<u32, Record<u32, u32>>, TempDir) -> Fut,
        Fut: Future<Output = ()>,
    >(
        f: F,
    ) {
        let (store, dir) = empty_non_volatile_store();
        f(store, dir).await;
    }

    macro_rules! flush_clears_dir {
        ($store: ident, $dir: ident) => {
            $store.put(42, 42).await.unwrap();
            assert!($store.contains(&42).await);

            $store.flush().await;
            assert_eq!(0, fs::read_dir($dir).unwrap().count())
        };
    }

    #[tokio::test]
    async fn flush_clears_dir() {
        validate_against_volatile(|mut store, dir| async move {
            flush_clears_dir!(store, dir);
        })
        .await;
        validate_against_non_volatile(|mut store, dir| async move {
            flush_clears_dir!(store, dir);
        })
        .await;
    }

    macro_rules! contains {
        ($store: ident) => {
            assert!(!$store.contains(&42).await);

            $store.put(42, 42).await.unwrap();
            assert!($store.contains(&42).await);

            $store.put(45, 42).await.unwrap();
            assert!($store.contains(&42).await);

            $store.put(42, 0).await.unwrap();
            assert!($store.contains(&42).await);

            $store.delete(&42).await.unwrap();
            assert!(!$store.contains(&42).await);
        };
    }

    #[tokio::test]
    async fn contains() {
        validate_against_volatile(|mut store, dir| async move {
            let _dir = dir;
            contains!(store);
        })
        .await;
        validate_against_non_volatile(|mut store, dir| async move {
            let _dir = dir;
            contains!(store);
        })
        .await;
    }

    macro_rules! get_or_peek {
        ($func: ident, $store: ident) => {
            assert_eq!(None, $store.get(&42).await);

            $store.put(42, 42).await.unwrap();
            assert_eq!(42, $store.$func(&42).await.unwrap());
            assert_eq!(None, $store.$func(&45).await);

            $store.put(45, 42).await.unwrap();
            assert_eq!(42, $store.$func(&42).await.unwrap());
            assert_eq!(42, $store.$func(&45).await.unwrap());

            $store.put(42, 55).await.unwrap();
            assert_eq!(55, $store.$func(&42).await.unwrap());
            assert_eq!(42, $store.$func(&45).await.unwrap());
        };
    }

    #[tokio::test]
    async fn get() {
        validate_against_volatile(|mut store, dir| async move {
            let _dir = dir;
            get_or_peek!(get, store);
        })
        .await;
        validate_against_non_volatile(|mut store, dir| async move {
            let _dir = dir;
            get_or_peek!(get, store);
        })
        .await;
    }

    #[tokio::test]
    async fn peek() {
        validate_against_volatile(|mut store, dir| async move {
            let _dir = dir;
            get_or_peek!(peek, store);
        })
        .await;
        validate_against_non_volatile(|mut store, dir| async move {
            let _dir = dir;
            get_or_peek!(peek, store);
        })
        .await;
    }

    macro_rules! keys {
        ($store: ident) => {
            assert_eq!(0, $store.keys().await.count());

            $store.put(42, 42).await.unwrap();
            assert_eq!(1, $store.keys().await.count());

            $store.put(45, 45).await.unwrap();
            assert_eq!(2, $store.keys().await.count());

            $store.put(45, 50).await.unwrap();
            let keys: BTreeSet<u32> = $store.keys().await.collect();
            assert!(keys.contains(&42));
            assert!(keys.contains(&45));
            assert_eq!(2, keys.len());
        };
    }

    #[tokio::test]
    async fn keys() {
        validate_against_volatile(|mut store, dir| async move {
            let _dir = dir;
            keys!(store);
        })
        .await;
        validate_against_non_volatile(|mut store, dir| async move {
            let _dir = dir;
            keys!(store);
        })
        .await;
    }

    macro_rules! delete {
        ($store: ident) => {
            $store.put(42, 42).await.unwrap();
            $store.put(45, 42).await.unwrap();
            assert!($store.contains(&42).await);
            assert!($store.contains(&45).await);

            $store.delete(&42).await.unwrap();
            assert!(!$store.contains(&42).await);
            assert!($store.contains(&45).await);
            assert!($store.delete(&42).await.unwrap().is_none());

            $store.delete(&45).await.unwrap();
            assert!(!$store.contains(&42).await);
            assert!(!$store.contains(&45).await);
        };
    }

    #[tokio::test]
    async fn delete() {
        validate_against_volatile(|mut store, dir| async move {
            let _dir = dir;
            delete!(store);
        })
        .await;
        validate_against_non_volatile(|mut store, dir| async move {
            let _dir = dir;
            delete!(store);
        })
        .await;
    }

    #[tokio::test]
    async fn volatile_store_clears_pre_existing_data() {
        let (store, _dir) = create_volatile_scenario().unwrap();
        assert_eq!(0, store.keys().await.count());
    }

    #[tokio::test]
    async fn volatile_store_clears_clears_data_on_clean_exit() {
        let (mut store, dir) = create_volatile_scenario().unwrap();
        store.put(45, 45).await.unwrap();

        assert_eq!(1, store.keys().await.count());
        assert_eq!(1, std::fs::read_dir(dir.path()).unwrap().count());
        assert!(std::fs::metadata(dir.path()).unwrap().is_dir());

        drop(store);

        assert!(std::fs::metadata(dir.path()).is_err_and(|e| e.kind() == ErrorKind::NotFound));
    }

    #[tokio::test]
    async fn non_volatile_rehydrates() {
        let (store, _dir) = create_non_volatile_scenario(true).unwrap();
        assert!(store.0.contains(&VALID_DATA1_KEY).await);
        assert_eq!(
            VALID_DATA1_KEY,
            store.0.get(&VALID_DATA1_KEY).await.unwrap()
        );
        assert!(store.0.contains(&VALID_DATA2_KEY).await);
        assert_eq!(42, store.0.get(&VALID_DATA2_KEY).await.unwrap());
    }

    #[tokio::test]
    async fn non_volatile_rehydrate_corrupt_data_dropped() {
        let (store, _dir) = create_non_volatile_scenario(false).unwrap();
        assert!(store.0.contains(&VALID_DATA1_KEY).await);
        assert_eq!(
            VALID_DATA1_KEY,
            store.0.get(&VALID_DATA1_KEY).await.unwrap()
        );
        assert!(!store.0.contains(&VALID_DATA2_KEY).await);
    }

    #[allow(clippy::type_complexity)]
    fn non_volatile_from_path(
        dir: &TempDir,
    ) -> Result<
        (
            DiscreteFileStoreNonVolatile<
                u32,
                Record<u32, u32>,
                JsonDiscreteFileSerializerDeserializer<Record<u32, u32>>,
            >,
            impl Iterator<Item = PathBuf> + Sized + '_,
        ),
        Error,
    > {
        DiscreteFileStoreNonVolatileJson::new(dir.path())
    }

    #[tokio::test]
    async fn non_volatile_rehydrate_duplicate_key_err() {
        let dir = create_with_valid_file();
        create_valid_data_1_in_dir(&dir, "z");
        assert!(non_volatile_from_path(&dir).is_err());
    }

    #[tokio::test]
    async fn non_volatile_rehydrate_from_empty() {
        let dir = TempDir::new("test").unwrap();
        let store = non_volatile_from_path(&dir).unwrap().0;
        assert_eq!(0, store.keys().await.count());
    }

    #[tokio::test]
    async fn non_volatile_directory_open_failure_aborts_construction() {
        let dir = create_with_valid_file();
        let original = fs::read(dir.path().join("a")).unwrap();
        let result = DiscreteFileStoreNonVolatileJson::<u32, Record<u32, u32>>::new_with_read_dir(
            dir.path().to_path_buf(),
            |directory| {
                assert!(directory.is_dir());
                Err::<Vec<Result<PathBuf, Error>>, _>(Error::new(
                    ErrorKind::PermissionDenied,
                    "injected directory open failure",
                ))
            },
        );
        let error = result
            .err()
            .expect("directory open failure must abort construction");
        assert_eq!(error.kind(), ErrorKind::PermissionDenied);
        assert_eq!(error.to_string(), "injected directory open failure");
        assert_eq!(fs::read(dir.path().join("a")).unwrap(), original);

        let (store, failures) = non_volatile_from_path(&dir).unwrap();
        assert_eq!(failures.count(), 0);
        assert_eq!(store.get(&VALID_DATA1_KEY).await, Some(42));
    }

    #[tokio::test]
    async fn non_volatile_directory_entry_failure_rejects_partial_index() {
        for read_first_record in [false, true] {
            let dir = create_with_valid_file();
            fs::write(dir.path().join("b"), VALID_DATA2).unwrap();
            let original_a = fs::read(dir.path().join("a")).unwrap();
            let original_b = fs::read(dir.path().join("b")).unwrap();
            let mut entries = Vec::new();
            if read_first_record {
                entries.push(Ok(dir.path().join("a")));
            }
            entries.push(Err(Error::new(
                ErrorKind::Interrupted,
                "injected directory entry failure",
            )));
            entries.push(Ok(dir.path().join("b")));
            let result =
                DiscreteFileStoreNonVolatileJson::<u32, Record<u32, u32>>::new_with_read_dir(
                    dir.path().to_path_buf(),
                    |_| Ok(entries),
                );
            let error = result
                .err()
                .expect("entry failure must not return a partial store");
            assert_eq!(error.kind(), ErrorKind::Interrupted);
            assert_eq!(error.to_string(), "injected directory entry failure");
            assert_eq!(fs::read(dir.path().join("a")).unwrap(), original_a);
            assert_eq!(fs::read(dir.path().join("b")).unwrap(), original_b);

            let (store, failures) = non_volatile_from_path(&dir).unwrap();
            assert_eq!(failures.count(), 0);
            assert_eq!(store.get(&VALID_DATA1_KEY).await, Some(42));
            assert_eq!(store.get(&VALID_DATA2_KEY).await, Some(42));
        }
    }

    #[tokio::test]
    async fn serialize_deserialize_struct_happy_path() {
        #[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
        struct Bar {
            foo: i32,
        }
        #[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
        struct Foo {
            bar: usize,
            cow: (Option<bool>, Bar),
        }

        let foo = Foo {
            bar: 123456,
            cow: (Some(false), Bar { foo: -42 }),
        };

        let dir = TempDir::new("test").unwrap();
        let mut store = DiscreteFileStoreVolatileJson::new(dir.path()).unwrap();
        store.put(32, foo.clone()).await.unwrap();

        assert_eq!(foo, store.get(&32).await.unwrap())
    }

    #[tokio::test]
    async fn bincode_volatile_round_trip() {
        let dir = TempDir::new("test").unwrap();
        let mut store = DiscreteFileStoreVolatileBincode::new(dir.path()).unwrap();
        let value = (256_u64, String::from("cache"));
        store.put(42_u32, value.clone()).await.unwrap();

        assert_eq!(store.get(&42).await, Some(value.clone()));
        assert_eq!(store.take(&42).await.unwrap(), Some((42, value)));
        assert_eq!(store.get(&42).await, None);
    }

    #[tokio::test]
    async fn bincode_standard_format_survives_restarts() {
        // Standard encoding: key 42, u64 value 256 (marker 251 + u16), then a length-prefixed string.
        const STANDARD_RECORD: &[u8] = &[42, 251, 0, 1, 3, b'a', b'b', b'c'];
        let dir = TempDir::new("test").unwrap();
        let path = dir.path().join("record");
        fs::write(&path, STANDARD_RECORD).unwrap();
        let value = (256_u64, String::from("abc"));
        {
            let (mut store, failures) = DiscreteFileStoreNonVolatileBincode::<
                u32,
                Record<u32, (u64, String)>,
            >::new(dir.path())
            .unwrap();
            assert_eq!(failures.count(), 0);
            assert_eq!(store.get(&42).await, Some(value.clone()));
            store.put(42, value.clone()).await.unwrap();
            assert_eq!(fs::read(&path).unwrap(), STANDARD_RECORD);
        }

        let (store, failures) =
            DiscreteFileStoreNonVolatileBincode::<u32, Record<u32, (u64, String)>>::new(dir.path())
                .unwrap();
        assert_eq!(failures.count(), 0);
        assert_eq!(store.get(&42).await, Some(value));
    }

    fn empty_volatile_store() -> (DiscreteFileStoreVolatileJson<u32, u32>, TempDir) {
        let dir = TempDir::new("test").unwrap();
        (DiscreteFileStoreVolatileJson::new(dir.path()).unwrap(), dir)
    }

    fn empty_non_volatile_store() -> (
        DiscreteFileStoreNonVolatileJson<u32, Record<u32, u32>>,
        TempDir,
    ) {
        let dir = TempDir::new("test").unwrap();
        let store = DiscreteFileStoreNonVolatileJson::new(dir.path()).unwrap().0;
        (store, dir)
    }

    fn create_volatile_scenario()
    -> Result<(DiscreteFileStoreVolatileJson<u32, u32>, TempDir), Error> {
        create_files(DiscreteFileStoreVolatileJson::new, true)
    }

    #[allow(clippy::type_complexity)]
    fn create_non_volatile_scenario(
        with_only_valid_data: bool,
    ) -> Result<
        (
            (
                DiscreteFileStoreNonVolatile<
                    u32,
                    Record<u32, u32>,
                    JsonDiscreteFileSerializerDeserializer<Record<u32, u32>>,
                >,
                impl Iterator<Item = PathBuf>,
            ),
            TempDir,
        ),
        Error,
    > {
        create_files(DiscreteFileStoreNonVolatileJson::new, with_only_valid_data)
    }

    fn create_valid_data_1_in_dir(dir: &TempDir, name: &str) {
        let mut file1 = File::create(dir.path().join(name)).unwrap();
        file1.write_all(VALID_DATA1.as_bytes()).unwrap();
    }

    fn create_with_valid_file() -> TempDir {
        let dir = TempDir::new("test").unwrap();
        create_valid_data_1_in_dir(&dir, "a");
        dir
    }

    fn create_files<F: Fn(PathBuf) -> Result<S, Error>, S>(
        factory: F,
        with_only_valid_data: bool,
    ) -> Result<(S, TempDir), Error> {
        let dir = create_with_valid_file();
        let mut file2 = File::create(dir.path().join("b")).unwrap();

        if with_only_valid_data {
            file2.write_all(VALID_DATA2.as_bytes()).unwrap();
        } else {
            file2.write_all("ajsd;f".as_bytes()).unwrap();
        }

        Ok((factory(dir.path().to_path_buf())?, dir))
    }
}

#[cfg(test)]
mod error_handling_tests {
    use super::*;

    #[test]
    fn small_serializations_propagate_buffer_flush_failures() {
        let directory = tempdir::TempDir::new_in(".", "cache-write-errors").unwrap();
        let path = directory.path().join("read-only");
        fs::write(&path, []).unwrap();

        let json = JsonDiscreteFileSerializerDeserializer::serialize(
            BufWriter::new(File::open(&path).unwrap()),
            &42_u32,
        )
        .unwrap_err();
        assert!(json.downcast_ref::<Error>().is_some());

        let bincode = BincodeDiscreteFileSerializerDeserializer::serialize(
            BufWriter::new(File::open(&path).unwrap()),
            &42_u32,
        )
        .unwrap_err();
        assert!(bincode.downcast_ref::<Error>().is_some());
        assert!(fs::read(path).unwrap().is_empty());
    }

    #[tokio::test]
    async fn fallible_reads_distinguish_absence_and_preserve_decode_errors() {
        let directory = tempdir::TempDir::new_in(".", "cache-read-errors").unwrap();
        let mut json =
            DiscreteFileStoreVolatileJson::<u32, u32>::new(directory.path().join("json")).unwrap();
        assert_eq!(json.try_get(&1).await.unwrap(), None);
        json.put(1, 42).await.unwrap();
        let path = json.index[&1].clone();
        fs::write(&path, b"not-json").unwrap();
        assert!(
            json.try_get(&1)
                .await
                .unwrap_err()
                .is::<serde_json::Error>()
        );
        assert!(
            json.try_peek(&1)
                .await
                .unwrap_err()
                .is::<serde_json::Error>()
        );
        assert_eq!(json.get(&1).await, None);
        assert_eq!(json.peek(&1).await, None);
        assert!(json.take(&1).await.unwrap_err().is::<serde_json::Error>());
        assert!(json.contains(&1).await);
        fs::remove_file(&path).unwrap();
        assert_eq!(json.try_get(&1).await.unwrap(), None);
        assert_eq!(json.try_peek(&1).await.unwrap(), None);
        assert_eq!(json.delete(&1).await.unwrap(), Some(1));
        assert!(!json.contains(&1).await);

        let (mut binary, _) = DiscreteFileStoreNonVolatileBincode::<u32, Record<u32, u32>>::new(
            directory.path().join("binary"),
        )
        .unwrap();
        binary.put(1, 42).await.unwrap();
        let path = binary.index[&1].clone();
        fs::write(&path, []).unwrap();
        assert!(
            binary
                .try_get(&1)
                .await
                .unwrap_err()
                .is::<bincode::error::DecodeError>()
        );
        assert!(
            binary
                .try_peek(&1)
                .await
                .unwrap_err()
                .is::<bincode::error::DecodeError>()
        );
        assert_eq!(binary.get(&1).await, None);
        assert_eq!(binary.peek(&1).await, None);
        fs::remove_file(&path).unwrap();
        assert_eq!(binary.try_get(&1).await.unwrap(), None);
        assert_eq!(binary.try_peek(&1).await.unwrap(), None);
        assert_eq!(
            binary.flush().await.map(Result::unwrap).collect_vec(),
            vec![1]
        );
        assert!(!binary.contains(&1).await);
    }

    #[test]
    fn legacy_serializer_gets_fallible_adapter() {
        struct Legacy;

        impl DiscreteFileSerializerDeserializer<u32> for Legacy {
            fn serialize(_: BufWriter<File>, _: &u32) -> CacheBrownsResult<()> {
                Ok(())
            }

            fn deserialize(_: BufReader<File>) -> Option<u32> {
                None
            }
        }

        let directory = tempdir::TempDir::new_in(".", "cache-legacy-serde").unwrap();
        let path = directory.path().join("record");
        fs::write(&path, []).unwrap();
        let error =
            Legacy::deserialize_result(BufReader::new(File::open(path).unwrap())).unwrap_err();
        assert_eq!(
            error.downcast_ref::<Error>().unwrap().kind(),
            ErrorKind::InvalidData
        );
    }

    #[tokio::test]
    async fn volatile_clear_handles_missing_directory_and_remains_usable() {
        let directory = tempdir::TempDir::new_in(".", "cache-clear").unwrap();
        let path = directory.path().join("new-directory");
        let mut store = DiscreteFileStoreVolatileJson::<u32, u32>::new(&path).unwrap();
        store.put(1, 42).await.unwrap();
        store.clear().unwrap();
        assert!(!store.contains(&1).await);
        assert!(path.is_dir());
        store.put(2, 43).await.unwrap();
        fs::remove_dir_all(&path).unwrap();
        store.clear().unwrap();
        assert_eq!(store.keys().await.count(), 0);
        store.put(3, 44).await.unwrap();
        assert_eq!(store.try_get(&3).await.unwrap(), Some(44));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn denied_deletions_retain_paths_and_flush_attempts_every_key() {
        use std::{fs::OpenOptions, os::windows::fs::OpenOptionsExt};

        let directory = tempdir::TempDir::new_in(".", "cache-delete-retry").unwrap();
        let (mut store, _) =
            DiscreteFileStoreNonVolatileJson::<u32, Record<u32, u32>>::new(directory.path())
                .unwrap();
        store.put(1, 10).await.unwrap();
        store.put(2, 20).await.unwrap();
        store.put(3, 30).await.unwrap();
        let path = store.index[&1].clone();
        let held = OpenOptions::new()
            .read(true)
            .share_mode(0)
            .open(&path)
            .unwrap();
        let error = store.delete(&1).await.unwrap_err();
        assert_eq!(
            error.downcast_ref::<Error>().unwrap().raw_os_error(),
            Some(32)
        );
        assert_eq!(store.index.get(&1), Some(&path));
        assert!(store.try_get(&1).await.unwrap_err().is::<Error>());
        assert!(store.try_peek(&1).await.unwrap_err().is::<Error>());
        fs::remove_file(&store.index[&3]).unwrap();
        let results = store.flush().await.collect_vec();
        assert_eq!(results.iter().filter(|result| result.is_err()).count(), 1);
        let removed = results
            .into_iter()
            .filter_map(Result::ok)
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(removed, std::collections::BTreeSet::from([2, 3]));
        assert_eq!(store.index.get(&1), Some(&path));
        assert!(path.exists());
        drop(held);
        assert_eq!(
            store.flush().await.map(Result::unwrap).collect_vec(),
            vec![1]
        );
        assert!(!path.exists());

        store.put(4, 40).await.unwrap();
        let path = store.index[&4].clone();
        let held = OpenOptions::new()
            .read(true)
            .share_mode(0)
            .open(&path)
            .unwrap();
        assert!(store.delete(&4).await.is_err());
        drop(held);
        assert_eq!(store.delete(&4).await.unwrap(), Some(4));
        assert!(!path.exists());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn volatile_clear_preserves_index_on_denial_and_can_retry() {
        use std::{fs::OpenOptions, os::windows::fs::OpenOptionsExt};

        let directory = tempdir::TempDir::new_in(".", "cache-clear-retry").unwrap();
        let mut store = DiscreteFileStoreVolatileJson::<u32, u32>::new(directory.path()).unwrap();
        store.put(1, 10).await.unwrap();
        let path = store.index[&1].clone();
        let held = OpenOptions::new()
            .read(true)
            .share_mode(0)
            .open(&path)
            .unwrap();
        let error = DiscreteFileStoreVolatileJson::<u32, u32>::new(directory.path())
            .err()
            .expect("initial cleanup must propagate sharing violations");
        assert_eq!(error.raw_os_error(), Some(32));
        assert!(store.clear().unwrap_err().is::<Error>());
        assert_eq!(store.index.get(&1), Some(&path));
        drop(held);
        store.clear().unwrap();
        assert_eq!(store.keys().await.count(), 0);
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 0);
        store.put(2, 20).await.unwrap();
        assert_eq!(store.try_get(&2).await.unwrap(), Some(20));
    }
}

#[cfg(test)]
mod recovery_tests {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };

    use super::*;
    use crate::{
        hydration::{CacheLookupSuccess, pull::PullHydrator},
        managed_cache::{CacheLookupFailure, InvalidCacheEntryBehavior, ManagedCache},
        source_of_record::SourceOfRecord,
    };

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    struct Value(i32);

    impl From<CacheLookupSuccess<Value>> for Value {
        fn from(value: CacheLookupSuccess<Value>) -> Self {
            value.into_inner()
        }
    }

    #[derive(Clone)]
    struct Source {
        values: Arc<Mutex<HashMap<i32, Value>>>,
        available: Arc<AtomicBool>,
        fetches: Arc<AtomicUsize>,
    }

    impl Source {
        fn new() -> Self {
            Self {
                values: Arc::new(Mutex::new(HashMap::from([(1, Value(10)), (2, Value(20))]))),
                available: Arc::new(AtomicBool::new(true)),
                fetches: Arc::new(AtomicUsize::new(0)),
            }
        }
    }

    impl SourceOfRecord for Source {
        type Key = i32;
        type Value = Value;

        async fn retrieve<Q: Borrow<i32> + Sync>(&self, key: &Q) -> Option<Value> {
            self.fetches.fetch_add(1, Ordering::SeqCst);
            self.available
                .load(Ordering::SeqCst)
                .then(|| self.values.lock().unwrap().get(key.borrow()).cloned())
                .flatten()
        }

        async fn is_valid(&self, key: &i32, value: &Value) -> bool {
            self.values.lock().unwrap().get(key) == Some(value)
        }
    }

    type Disk<Serde> = DiscreteFileStoreNonVolatile<i32, Record<i32, Value>, Serde>;

    fn reopen<Serde>(path: &Path) -> (Disk<Serde>, Vec<PathBuf>)
    where
        Serde: DiscreteFileSerializerDeserializer<Record<i32, Value>> + Send,
    {
        let (store, failures) = Disk::<Serde>::new(path).unwrap();
        (store, failures.collect())
    }

    #[tokio::test]
    async fn json_restart_drops_corruption_and_revalidates_surviving_records() {
        restart_recovery::<JsonDiscreteFileSerializerDeserializer<Record<i32, Value>>>().await;
    }

    #[tokio::test]
    async fn bincode_restart_drops_corruption_and_revalidates_surviving_records() {
        restart_recovery::<BincodeDiscreteFileSerializerDeserializer<Record<i32, Value>>>().await;
    }

    #[tokio::test]
    async fn json_enumeration_failure_preserves_restart_recovery() {
        enumeration_failure_recovery::<JsonDiscreteFileSerializerDeserializer<Record<i32, Value>>>(
        )
        .await;
    }

    #[tokio::test]
    async fn bincode_enumeration_failure_preserves_restart_recovery() {
        enumeration_failure_recovery::<BincodeDiscreteFileSerializerDeserializer<Record<i32, Value>>>()
            .await;
    }

    async fn enumeration_failure_recovery<Serde>()
    where
        Serde: DiscreteFileSerializerDeserializer<Record<i32, Value>> + Send + Sync,
    {
        for fail_at in [None, Some(0), Some(1), Some(2)] {
            let directory = tempdir::TempDir::new_in(".", "cache-enumeration-recovery").unwrap();
            let (mut store, failures) = reopen::<Serde>(directory.path());
            assert!(failures.is_empty());
            store.put(1, Value(10)).await.unwrap();
            store.put(2, Value(20)).await.unwrap();
            let paths = [
                store.index.get(&1).unwrap().clone(),
                store.index.get(&2).unwrap().clone(),
            ];
            let original = paths.each_ref().map(|path| fs::read(path).unwrap());
            drop(store);

            let result = Disk::<Serde>::new_with_read_dir(directory.path().to_path_buf(), |path| {
                assert_eq!(path, directory.path());
                assert!(path.is_dir());
                let error = Error::new(ErrorKind::Interrupted, "injected enumeration failure");
                let Some(fail_at) = fail_at else {
                    return Err(error);
                };
                let mut entries: Vec<_> = paths[..fail_at].iter().cloned().map(Ok).collect();
                entries.push(Err(error));
                Ok(entries.into_iter().chain(std::iter::once_with(|| {
                    panic!("enumeration must stop at the first entry error")
                })))
            });
            let error = result
                .err()
                .expect("an incomplete scan must not yield a store");
            assert_eq!(error.kind(), ErrorKind::Interrupted);
            assert_eq!(error.to_string(), "injected enumeration failure");
            assert_eq!(fs::read_dir(directory.path()).unwrap().count(), paths.len());
            for (path, bytes) in paths.iter().zip(original) {
                assert_eq!(fs::read(path).unwrap(), bytes);
            }

            let source = Source::new();
            source.values.lock().unwrap().insert(2, Value(21));
            source.available.store(false, Ordering::SeqCst);
            let (store, failures) = reopen::<Serde>(directory.path());
            assert!(failures.is_empty());
            let mut cache = ManagedCache::new(
                PullHydrator::new(store, source.clone()),
                InvalidCacheEntryBehavior::ReturnNotValid,
            );
            assert_eq!(
                cache.get(&1).await.unwrap(),
                CacheLookupSuccess::Hit(Value(10))
            );
            assert_eq!(source.fetches.load(Ordering::SeqCst), 0);
            assert!(matches!(
                cache.get(&2).await,
                Err(CacheLookupFailure::NotValid)
            ));
            source.available.store(true, Ordering::SeqCst);
            assert_eq!(
                cache.get(&2).await.unwrap(),
                CacheLookupSuccess::Refresh(Value(21))
            );
            drop(cache);

            let (store, failures) = reopen::<Serde>(directory.path());
            assert!(failures.is_empty());
            source.available.store(false, Ordering::SeqCst);
            let fetches = source.fetches.load(Ordering::SeqCst);
            let mut cache = ManagedCache::new(
                PullHydrator::new(store, source.clone()),
                InvalidCacheEntryBehavior::ReturnNotValid,
            );
            assert_eq!(
                cache.get(&2).await.unwrap(),
                CacheLookupSuccess::Hit(Value(21))
            );
            assert_eq!(source.fetches.load(Ordering::SeqCst), fetches);
        }
    }

    async fn restart_recovery<Serde>()
    where
        Serde: DiscreteFileSerializerDeserializer<Record<i32, Value>> + Send + Sync,
    {
        let directory = tempdir::TempDir::new_in(".", "cache-restart-recovery").unwrap();
        let (mut store, failures) = reopen::<Serde>(directory.path());
        assert!(failures.is_empty());
        store.put(1, Value(10)).await.unwrap();
        store.put(2, Value(20)).await.unwrap();
        let corrupt_path = store.index.get(&2).unwrap().clone();
        drop(store);
        fs::write(&corrupt_path, []).unwrap();

        let source = Source::new();
        source.available.store(false, Ordering::SeqCst);
        let (store, failures) = reopen::<Serde>(directory.path());
        assert_eq!(failures, vec![corrupt_path.clone()]);
        let mut cache = ManagedCache::new(
            PullHydrator::new(store, source.clone()),
            InvalidCacheEntryBehavior::ReturnNotValid,
        );
        assert_eq!(
            cache.get(&1).await.unwrap(),
            CacheLookupSuccess::Hit(Value(10))
        );
        assert_eq!(source.fetches.load(Ordering::SeqCst), 0);
        assert!(matches!(
            cache.get(&2).await,
            Err(CacheLookupFailure::NotFound)
        ));
        source.available.store(true, Ordering::SeqCst);
        assert_eq!(
            cache.get(&2).await.unwrap(),
            CacheLookupSuccess::Miss(Value(20))
        );

        source.values.lock().unwrap().insert(1, Value(11));
        source.available.store(false, Ordering::SeqCst);
        assert!(matches!(
            cache.get(&1).await,
            Err(CacheLookupFailure::NotValid)
        ));
        source.available.store(true, Ordering::SeqCst);
        assert_eq!(
            cache.get(&1).await.unwrap(),
            CacheLookupSuccess::Refresh(Value(11))
        );
        drop(cache);

        let (store, failures) = reopen::<Serde>(directory.path());
        assert_eq!(failures, vec![corrupt_path.clone()]);
        fs::remove_file(corrupt_path).unwrap();
        source.available.store(false, Ordering::SeqCst);
        let fetches = source.fetches.load(Ordering::SeqCst);
        let mut cache = ManagedCache::new(
            PullHydrator::new(store, source.clone()),
            InvalidCacheEntryBehavior::ReturnNotValid,
        );
        assert_eq!(
            cache.get(&1).await.unwrap(),
            CacheLookupSuccess::Hit(Value(11))
        );
        assert_eq!(
            cache.get(&2).await.unwrap(),
            CacheLookupSuccess::Hit(Value(20))
        );
        assert_eq!(source.fetches.load(Ordering::SeqCst), fetches);
        drop(cache);
        let (_store, failures) = reopen::<Serde>(directory.path());
        assert!(failures.is_empty());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn failed_physical_delete_and_locked_rehydration_remain_validated() {
        use std::{fs::OpenOptions, os::windows::fs::OpenOptionsExt};

        let directory = tempdir::TempDir::new_in(".", "cache-delete-restart").unwrap();
        let (mut store, failures) =
            reopen::<JsonDiscreteFileSerializerDeserializer<Record<i32, Value>>>(directory.path());
        assert!(failures.is_empty());
        store.put(1, Value(10)).await.unwrap();
        let path = store.index.get(&1).unwrap().clone();
        let held = OpenOptions::new()
            .read(true)
            .share_mode(0)
            .open(&path)
            .unwrap();
        assert!(store.delete(&1).await.is_err());
        assert!(store.contains(&1).await);
        drop(store);

        let source = Source::new();
        source.values.lock().unwrap().insert(1, Value(11));
        source.available.store(false, Ordering::SeqCst);
        let (store, failures) =
            reopen::<JsonDiscreteFileSerializerDeserializer<Record<i32, Value>>>(directory.path());
        assert_eq!(failures, vec![path]);
        let mut cache = ManagedCache::new(
            PullHydrator::new(store, source.clone()),
            InvalidCacheEntryBehavior::ReturnNotValid,
        );
        assert!(matches!(
            cache.get(&1).await,
            Err(CacheLookupFailure::NotFound)
        ));
        drop(cache);
        drop(held);

        let (store, failures) =
            reopen::<JsonDiscreteFileSerializerDeserializer<Record<i32, Value>>>(directory.path());
        assert!(failures.is_empty());
        let mut cache = ManagedCache::new(
            PullHydrator::new(store, source.clone()),
            InvalidCacheEntryBehavior::ReturnNotValid,
        );
        assert!(matches!(
            cache.get(&1).await,
            Err(CacheLookupFailure::NotValid)
        ));
        source.available.store(true, Ordering::SeqCst);
        assert_eq!(
            cache.get(&1).await.unwrap(),
            CacheLookupSuccess::Refresh(Value(11))
        );
        cache.stop_tracking(&1).await.unwrap();
        drop(cache);
        let (store, failures) =
            reopen::<JsonDiscreteFileSerializerDeserializer<Record<i32, Value>>>(directory.path());
        assert!(failures.is_empty());
        assert_eq!(store.keys().await.count(), 0);
    }
}
