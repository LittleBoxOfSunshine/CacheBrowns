pub mod fifo;
mod insertion_order;
pub mod lifo;
pub mod lru;
pub mod mru;
pub mod slru;
pub mod tlru;
pub mod ttl;

fn validate_initial_capacity(
    count: usize,
    capacity: std::num::NonZeroUsize,
) -> crate::CacheBrownsResult<()> {
    if count > capacity.get() {
        return Err(Box::new(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("Store contains {count} entries, exceeding capacity {capacity}"),
        )));
    }
    Ok(())
}
