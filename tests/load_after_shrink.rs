//! `load` after the cache shrank from a much larger size, and TTL metadata.
use std::time::Duration;
use svcache::{CacheKey, SvCache};

#[derive(Clone, Debug, PartialEq)]
struct Item(u64);
impl CacheKey for Item {
    type Id = u64;
    fn id(&self) -> u64 {
        self.0
    }
}

#[test]
fn load_after_shrink_replaces_contents() {
    let c = SvCache::new();
    for i in 0..50_000 {
        c.insert(Item(i));
    }
    for i in 10..50_000 {
        c.remove(&i);
    }
    assert_eq!(c.len(), 10);
    // Keep 5..10, drop 0..5, add 100..105.
    c.load((5..10).chain(100..105).map(Item).collect());
    assert_eq!(c.len(), 10);
    for i in 0..5 {
        assert!(c.get_by_id(i).is_none(), "{i} should be gone");
    }
    for i in (5..10).chain(100..105) {
        assert_eq!(c.get_by_id(i), Some(Item(i)));
    }
    // The list stays consistent for later inserts and removals.
    c.insert(Item(7_000));
    assert_eq!(c.len(), 11);
    c.clear();
    assert!(c.is_empty());
}

#[test]
fn metadata_reports_sub_second_ttl_in_ms() {
    let c = SvCache::<Item>::with_ttl(Duration::from_millis(500));
    let m = c.metadata();
    assert_eq!(m.ttl_secs, Some(0));
    assert_eq!(m.ttl_ms, Some(500));
    assert_eq!(SvCache::<Item>::new().metadata().ttl_ms, None);
}
