use std::{
    borrow::Borrow,
    collections::{HashMap, hash_map::Drain},
    fmt::Debug,
    fs,
    fs::File,
    hash::Hash,
    io::{BufReader, BufWriter, Error, ErrorKind},
    path::{Path, PathBuf},
    vec,
};

use itertools::Itertools;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use uuid::Uuid;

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
/// Before using, *strongly consider* using [`DiscreteFileStoreVolatile`] instead. Do you really
/// *need* this cache to rehydrate without hitting the source of record? Is the cost high when weighed
/// against the frequency of cold starts? Using the Non-Volatile variant prevents using restarts to
/// clear corruption. Additionally, the application must consider N vs N+1 schema issues when
/// downgrading or upgrading the executable. Use [`Self::new_versioned`] to automatically discard
/// persisted data when an application-defined version key changes.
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
    /// left unchanged. Callers may explicitly choose another cache after handling the error.
    pub fn new<P: Into<PathBuf>>(
        cache_directory: P,
    ) -> Result<(Self, impl Iterator<Item = PathBuf>), Error> {
        Self::new_with_read_dir(cache_directory.into(), |directory| {
            fs::read_dir(directory)
                .map(|entries| entries.map(|entry| entry.map(|entry| entry.path())))
        })
    }

    /// Reopens a cache only when its persisted version key equals `version`.
    ///
    /// The version may be any serializable, deserializable type supporting equality. It is stored
    /// as JSON in `version.json`, separately from the records in the `records` subdirectory, so
    /// incompatible records are never deserialized before checking the version. Record serialization
    /// still uses `Serde`. Choose a new version whenever the key/value schema or serializer changes.
    ///
    /// A missing, malformed, or unequal version causes the entire cache directory to be purged
    /// before an empty store is created. This includes data written by [`Self::new`]. Matching
    /// versions preserve records across restarts; dropping or flushing the store preserves the
    /// version marker. Individual unreadable records are reported as with [`Self::new`].
    ///
    /// The directory must be exclusively owned by this cache, with no concurrent store instances
    /// or external modifications. Do not mix versioned and unversioned constructors on the same
    /// directory. A failed reset may leave the directory partially cleared; no store is returned.
    ///
    /// # Errors
    ///
    /// Returns an error if serializing the requested version, reading its marker (other than a
    /// missing or malformed marker), purging old data, writing the marker, or opening the store
    /// fails. A new marker is written only after all old data has been removed.
    ///
    /// ```
    /// use cache_browns::store::{
    ///     Store,
    ///     discrete_files::{DiscreteFileStoreNonVolatileJson, Record},
    /// };
    ///
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let dir = tempdir::TempDir::new("versioned-cache").unwrap();
    /// let (mut store, failures) =
    ///     DiscreteFileStoreNonVolatileJson::<u32, Record<u32, String>>::new_versioned(
    ///         dir.path(),
    ///         (2_u32, String::from("json")),
    ///     ).unwrap();
    /// assert_eq!(failures.count(), 0);
    /// store.put(42, String::from("cached")).await.unwrap();
    /// # }
    /// ```
    pub fn new_versioned<P, Version>(
        cache_directory: P,
        version: Version,
    ) -> Result<(Self, impl Iterator<Item = PathBuf>), Error>
    where
        P: Into<PathBuf>,
        Version: Serialize + DeserializeOwned + PartialEq,
    {
        let cache_directory = cache_directory.into();
        let marker = cache_directory.join("version.json");
        let serialized_version = serde_json::to_vec(&version)?;
        let matches = match File::open(&marker) {
            Ok(file) => match serde_json::from_reader::<_, Version>(BufReader::new(file)) {
                Ok(existing) => existing == version,
                Err(error) if error.is_io() => return Err(error.into()),
                Err(_) => false,
            },
            Err(error) if error.kind() == ErrorKind::NotFound => false,
            Err(error) => return Err(error),
        };

        if !matches {
            match fs::remove_dir_all(&cache_directory) {
                Ok(()) => {}
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
            fs::create_dir_all(&cache_directory)?;
            fs::write(marker, serialized_version)?;
        }

        Self::new(cache_directory.join("records"))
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

            if let Some(record) = get::<Serde, Record<Key, Value>>(&path) {
                if store.index.insert(record.key.clone(), path).is_some() {
                    return Err(Error::new(
                        ErrorKind::InvalidData,
                        format!("Duplicate key {:?}", record.key),
                    ));
                }
            } else {
                failures.push(path);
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
        self.peek(key).await
    }

    async fn poke<Q: Borrow<Self::Key> + Sync>(&self, _key: &Q) {}

    async fn peek<Q: Borrow<Key> + Sync>(&self, key: &Q) -> Option<Value> {
        if let Some(path) = self.index.get(key.borrow()) {
            return Some(get::<Serde, Record<Key, Value>>(path)?.value);
        }

        None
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
        flush::<Key>(self.index.drain())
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
/// [`DiscreteFileStoreVolatile`] will also purge files when it is dropped. The purge during
/// construction is done handle orphaned data from a previous unexpected exit.
///
/// An index of key to path mappings is held in memory.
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
        fs::remove_dir_all(cache_directory.as_path())?;
        fs::create_dir_all(cache_directory.as_path())?;

        Ok(Self {
            cache_directory,
            index: HashMap::new(),
            phantom_serde: Default::default(),
            phantom_value: Default::default(),
        })
    }
}

impl<Key, Value, Serde> Drop for DiscreteFileStoreVolatile<Key, Value, Serde>
where
    Key: Clone + Eq + Hash + Serialize + for<'a> Deserialize<'a> + Debug,
    Value: Serialize + for<'a> Deserialize<'a>,
    Serde: DiscreteFileSerializerDeserializer<Value>,
{
    fn drop(&mut self) {
        // Best-effort. Any errors can be address by the attempt made on next construction.
        let _ = fs::remove_dir_all(self.cache_directory.as_path());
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
        self.peek(key).await
    }

    async fn poke<Q: Borrow<Self::Key> + Sync>(&self, _key: &Q) {}

    async fn peek<Q: Borrow<Key> + Sync>(&self, key: &Q) -> Option<Value> {
        if let Some(path) = self.index.get(key.borrow()) {
            return get::<Serde, Value>(path);
        }

        None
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
        // let record =
        take::<Serde, Key, Value>(&mut self.index, key.borrow())
        //?;

        // match record {
        //     None => Ok(None),
        //     Some(record) => Ok(Some((record.0, Cow::Owned(record.1))))
        // }
    }

    async fn flush(&mut self) -> Self::FlushResultIterator {
        flush::<Key>(self.index.drain())
    }

    async fn keys(&self) -> Self::KeyIterator {
        self.index.keys().cloned().collect_vec().into_iter()
    }

    async fn contains<Q: Borrow<Self::Key> + Sync>(&self, key: &Q) -> bool {
        self.index.contains_key(key.borrow())
    }
}

// Shared implementation of get
fn get<Serde, Value>(path: &PathBuf) -> Option<Value>
where
    Value: Clone + Serialize + for<'a> Deserialize<'a>,
    Serde: DiscreteFileSerializerDeserializer<Value> + Send,
{
    if let Ok(file) = File::open(path) {
        return Serde::deserialize(BufReader::new(file));
    }

    None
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
    if let Some((key, path)) = index.remove_entry(key) {
        fs::remove_file(path)
            .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + 'static>)?;
        return Ok(Some(key));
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
        && let Some(value) = get::<Serde, Value>(path)
        && let Some(key) = delete(index, key)?
    {
        return Ok(Some((key, value)));
    }

    Ok(None)
}

// Shared implementation of flush
fn flush<Key>(records: Drain<'_, Key, PathBuf>) -> vec::IntoIter<CacheBrownsResult<Key>> {
    records
        .into_iter()
        .map(|(k, path)| {
            fs::remove_file(path)
                .map(|_| k)
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + 'static>)
        })
        .collect_vec()
        .into_iter()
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

/// Serialized key/value envelope used by [`DiscreteFileStoreNonVolatile`].
#[derive(Serialize, Deserialize, Clone)]
pub struct Record<Key, Value> {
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
    fn serialize(buffered_writer: BufWriter<File>, value: &Value) -> CacheBrownsResult<()>;

    fn deserialize(buffered_reader: BufReader<File>) -> Option<Value>;
}

// TODO: dyn Error needs to propagate through maybe? Or at least a logging call back?
// This process will determine the outcome of the old todo off is this too laborious since the
// trait functions are infallible or yes/no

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
    fn serialize(buffered_writer: BufWriter<File>, value: &Value) -> CacheBrownsResult<()> {
        serde_json::to_writer(buffered_writer, &value)
            .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + 'static>)
    }

    fn deserialize(buffered_reader: BufReader<File>) -> Option<Value> {
        serde_json::from_reader(buffered_reader).ok()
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
        )
        .map(|_| ())
        .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + 'static>)
    }

    fn deserialize(mut buffered_reader: BufReader<File>) -> Option<Value> {
        bincode::serde::decode_from_std_read(&mut buffered_reader, bincode::config::standard()).ok()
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
            BincodeDiscreteFileSerializerDeserializer, DiscreteFileSerializerDeserializer,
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
    async fn versioned_store_preserves_matching_data_and_marker_after_flush() {
        async fn round_trip<Serde>()
        where
            Serde: DiscreteFileSerializerDeserializer<Record<u32, String>> + Send + Sync,
        {
            #[derive(Serialize, Deserialize, PartialEq)]
            struct Version {
                schema: u32,
                application: String,
            }

            let version = || Version {
                schema: 3,
                application: String::from("cache"),
            };
            let dir = TempDir::new("versioned-cache").unwrap();
            let path = dir.path().join("not-created-yet");
            let (mut store, failures) = DiscreteFileStoreNonVolatile::<
                u32,
                Record<u32, String>,
                Serde,
            >::new_versioned(&path, version())
            .unwrap();
            assert_eq!(failures.count(), 0);
            store.put(42, String::from("persisted")).await.unwrap();
            drop(store);

            let (mut store, failures) = DiscreteFileStoreNonVolatile::<
                u32,
                Record<u32, String>,
                Serde,
            >::new_versioned(&path, version())
            .unwrap();
            assert_eq!(failures.count(), 0);
            assert_eq!(store.get(&42).await, Some(String::from("persisted")));
            let marker = fs::read(path.join("version.json")).unwrap();
            let flushed: Vec<_> = store.flush().await.map(Result::unwrap).collect();
            assert_eq!(flushed, vec![42]);
            assert_eq!(fs::read(path.join("version.json")).unwrap(), marker);
            drop(store);

            let (store, failures) =
                DiscreteFileStoreNonVolatile::<u32, Record<u32, String>, Serde>::new_versioned(
                    &path,
                    version(),
                )
                .unwrap();
            assert_eq!(failures.count(), 0);
            assert_eq!(store.keys().await.count(), 0);
        }

        round_trip::<JsonDiscreteFileSerializerDeserializer<Record<u32, String>>>().await;
        round_trip::<BincodeDiscreteFileSerializerDeserializer<Record<u32, String>>>().await;
    }

    #[tokio::test]
    async fn version_change_purges_before_loading_incompatible_records_and_supports_downgrades() {
        let dir = TempDir::new("versioned-cache").unwrap();
        let (mut store, _) =
            DiscreteFileStoreNonVolatileBincode::<u32, Record<u32, u32>>::new_versioned(
                dir.path(),
                1_u32,
            )
            .unwrap();
        store.put(42, 42).await.unwrap();
        drop(store);
        fs::write(dir.path().join("records").join("corrupt"), b"bad").unwrap();
        fs::write(dir.path().join("extra"), b"old state").unwrap();

        let (mut store, failures) =
            DiscreteFileStoreNonVolatileBincode::<u32, Record<u32, String>>::new_versioned(
                dir.path(),
                2_u32,
            )
            .unwrap();
        assert_eq!(failures.count(), 0);
        assert_eq!(store.keys().await.count(), 0);
        assert_eq!(fs::read_dir(dir.path().join("records")).unwrap().count(), 0);
        assert!(!dir.path().join("extra").exists());
        store.put(42, String::from("new schema")).await.unwrap();
        drop(store);

        let (store, failures) =
            DiscreteFileStoreNonVolatileBincode::<u32, Record<u32, u32>>::new_versioned(
                dir.path(),
                1_u32,
            )
            .unwrap();
        assert_eq!(failures.count(), 0);
        assert_eq!(store.get(&42).await, None);
        assert_eq!(fs::read_dir(dir.path().join("records")).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn versioned_store_purges_unversioned_or_invalid_version_state() {
        for marker in [None, Some("invalid JSON"), Some("\"incompatible type\"")] {
            let dir = create_with_valid_file();
            fs::create_dir(dir.path().join("records")).unwrap();
            fs::write(dir.path().join("records").join("old"), VALID_DATA2).unwrap();
            if let Some(marker) = marker {
                fs::write(dir.path().join("version.json"), marker).unwrap();
            }

            let (store, failures) =
                DiscreteFileStoreNonVolatileJson::<u32, Record<u32, u32>>::new_versioned(
                    dir.path(),
                    1_u32,
                )
                .unwrap();
            assert_eq!(failures.count(), 0);
            assert_eq!(store.keys().await.count(), 0);
            assert!(!dir.path().join("a").exists());
            assert_eq!(fs::read_dir(dir.path().join("records")).unwrap().count(), 0);
            assert_eq!(fs::read(dir.path().join("version.json")).unwrap(), b"1");
        }
    }

    #[tokio::test]
    async fn versioned_store_reports_bad_records_without_purging_matching_state() {
        let dir = TempDir::new("versioned-cache").unwrap();
        let (mut store, _) =
            DiscreteFileStoreNonVolatileJson::<u32, Record<u32, u32>>::new_versioned(
                dir.path(),
                1_u32,
            )
            .unwrap();
        store.put(42, 42).await.unwrap();
        drop(store);
        let corrupt = dir.path().join("records").join("corrupt");
        fs::write(&corrupt, b"bad").unwrap();

        let (store, failures) =
            DiscreteFileStoreNonVolatileJson::<u32, Record<u32, u32>>::new_versioned(
                dir.path(),
                1_u32,
            )
            .unwrap();
        assert_eq!(failures.collect::<Vec<_>>(), vec![corrupt.clone()]);
        assert!(corrupt.exists());
        assert_eq!(store.get(&42).await, Some(42));
    }

    #[test]
    fn versioned_store_marker_io_failure_does_not_purge() {
        let dir = create_with_valid_file();
        fs::create_dir(dir.path().join("version.json")).unwrap();
        let result = DiscreteFileStoreNonVolatileJson::<u32, Record<u32, u32>>::new_versioned(
            dir.path(),
            1_u32,
        );
        assert!(result.is_err());
        assert_eq!(
            fs::read_to_string(dir.path().join("a")).unwrap(),
            VALID_DATA1
        );
        assert!(dir.path().join("version.json").is_dir());
    }

    #[test]
    fn versioned_store_serialization_failure_does_not_purge() {
        #[derive(Deserialize, PartialEq)]
        struct InvalidVersion;

        impl Serialize for InvalidVersion {
            fn serialize<S: serde::Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom("injected serialization failure"))
            }
        }

        let dir = create_with_valid_file();
        let result = DiscreteFileStoreNonVolatileJson::<u32, Record<u32, u32>>::new_versioned(
            dir.path(),
            InvalidVersion,
        );
        let error = result.err().expect("version serialization must fail");
        assert!(error.to_string().contains("injected serialization failure"));
        assert_eq!(
            fs::read_to_string(dir.path().join("a")).unwrap(),
            VALID_DATA1
        );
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
        assert!(!store.contains(&1).await);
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
