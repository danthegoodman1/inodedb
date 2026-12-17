//! What a cold directory listing asks storage for, and what it can reuse.

use inodedb_core::keys::{self, KeyRange, KvRead};
use inodedb_core::query::{self, Query, QueryResult, Target};
use inodedb_core::types::{Ino, Name};
use inodedb_core::view::Read;
use inodedb_sim::harness::*;

fn list(after: Option<&str>, prefix: Option<&str>, limit: usize) -> Query {
    Query::List {
        target: Target::Path(p("d")),
        after: after.map(|s| Name::from(s.as_bytes())),
        prefix: prefix.map(|s| Name::from(s.as_bytes())),
        limit,
        budget: usize::MAX,
        attrs: false,
        values: false,
    }
}

fn cold(h: &mut Harness) -> Ino {
    h.writer.evict_all();
    let QueryResult::Stat { ino, .. } = h.stat("d") else {
        panic!("directory")
    };
    ino
}

fn needs(h: &Harness, q: &Query) -> Vec<Read> {
    query::run(h.writer.cache(), h.root, q).expect_err("cold")
}

fn check(h: &mut Harness, q: &Query, expected: &[&str], has_more: bool) {
    let QueryResult::List { entries, more, .. } = h.query(q.clone()).1 else {
        panic!("list")
    };
    assert_eq!(more, has_more);
    assert!(
        entries
            .iter()
            .map(|entry| &*entry.name)
            .eq(expected.iter().map(|s| s.as_bytes()))
    );
}

#[test]
fn short_listings_read_one_page_and_reuse_only_covered_names() {
    let mut h = Harness::new();
    h.ops([
        mkdir("d"),
        put("d/a", ""),
        put("d/aa", ""),
        put("d/ab", ""),
        put("d/b", ""),
        put("d/c", ""),
        put("d/z", ""),
    ]);
    let dir = cold(&mut h);
    let page = list(Some("a"), Some("a"), 1);
    let scan = |start: &[u8]| KvRead::Scan {
        range: KeyRange {
            start: keys::entry(dir, start),
            end: keys::prefix_end(&keys::entry_prefix(dir)),
        },
        limit: 2,
    };
    assert_eq!(needs(&h, &page)[0].kv(), scan(b"a\0"));
    let prefix = list(Some("a"), Some("b"), 1);
    assert_eq!(needs(&h, &prefix)[0].kv(), scan(b"b"));
    let long = "z".repeat(10_000);
    let past = list(Some(&long), None, 1);
    let mut bounded = vec![b'z'; inodedb_core::types::MAX_NAME];
    bounded.push(0);
    assert_eq!(needs(&h, &past)[0].kv(), scan(&bounded));
    check(&mut h, &past, &[], false);
    check(&mut h, &page, &["aa"], true);
    let reads = h.reads;
    check(&mut h, &page, &["aa"], true);
    assert_eq!(h.reads, reads);
    check(&mut h, &list(Some("c"), None, 2), &["z"], false);
    h.ops([unlink("d/ab")]);
    // The old page now holds only aa. The cached tail cannot fill the gap.
    let middle = list(Some("a"), None, 2);
    check(&mut h, &middle, &["aa", "b"], true);
    h.ops([put("d/aaa", "")]);
    check(&mut h, &middle, &["aa", "aaa"], true);
    check(&mut h, &prefix, &["b"], false);
    check(&mut h, &list(None, None, 1), &["a"], true);
    let reads = h.reads;
    check(
        &mut h,
        &list(None, None, 10),
        &["a", "aa", "aaa", "b", "c", "z"],
        false,
    );
    assert_eq!(h.reads, reads, "the pages together cover the directory");
    cold(&mut h);
    assert_eq!(needs(&h, &page)[0].kv(), scan(b"a\0"));
}

#[test]
fn a_listing_reads_each_inode_and_value_once_in_key_order() {
    let mut h = Harness::new();
    let first = h.ops([mkdir("d"), put("d/z", "one")]).version;
    let second = h.ops([put("d/a", "two"), link("d/z", "d/x")]).version;
    let ino = |h: &mut Harness, path| match h.stat(path) {
        QueryResult::Stat { ino, .. } => ino,
        other => panic!("{other:?}"),
    };
    let z = ino(&mut h, "d/z");
    let a = ino(&mut h, "d/a");
    cold(&mut h);
    let mut q = list(None, None, 10);
    check(&mut h, &q, &["a", "x", "z"], false);
    if let Query::List { attrs, .. } = &mut q {
        *attrs = true;
    }
    assert_eq!(needs(&h, &q), [Read::Inode(z), Read::Inode(a)]);
    check(&mut h, &q, &["a", "x", "z"], false);
    if let Query::List { values, .. } = &mut q {
        *values = true;
    }
    assert_eq!(
        needs(&h, &q),
        [Read::Value(z, first), Read::Value(a, second)]
    );
    let QueryResult::List { entries, .. } = h.query(q).1 else {
        panic!("list")
    };
    assert_eq!(entries.len(), 3);
    for (entry, (name, value)) in entries
        .iter()
        .zip([("a", "two"), ("x", "one"), ("z", "one")])
    {
        assert_eq!(&*entry.name, name.as_bytes());
        assert_eq!(entry.value.as_deref(), Some(value.as_bytes()));
    }
}
