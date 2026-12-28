//! `SimKvStore` answers as `HardwoodKvStore` does where a caller asks for something that no tree holds or can hold.

use elmdb_hardwood::HardwoodKvStore;
use elmdb_sim::SimKvStore;
use elmdb_storage::{DbFlags, KvCursor, KvMut, KvRead, KvStore, KvWrite, StorageError};

/// The answer, or what kind of error it is
fn told<T: std::fmt::Debug>(answer: Result<T, StorageError>) -> String {
    match answer {
        Ok(value) => format!("{value:?}"),
        Err(StorageError::InvalidArgument(_)) => "InvalidArgument".to_owned(),
        Err(StorageError::BadValSize { len }) => format!("BadValSize of {len}"),
        Err(other) => format!("another error: {other:?}"),
    }
}

fn answers(store: &impl KvStore) -> Vec<(&'static str, String)> {
    const TOO_LONG: usize = (960 << 10) + 1;
    let long = vec![b'x'; TOO_LONG];
    let mut tx = store.begin_write().unwrap();
    let tree = tx.open_subdb("tree", DbFlags::DEFAULT).unwrap();
    let numbers = tx.open_subdb("numbers", DbFlags::INTEGER_KEY).unwrap();
    tx.put(tree, b"key", b"value").unwrap();
    tx.put(numbers, &2_u64.to_ne_bytes(), b"two").unwrap();
    let sought = told(tx.cursor(tree).unwrap().seek_ge(b"").map(|entry| entry.is_some()));
    let mut answers = vec![
        ("seek from the empty key", sought),
        ("get the empty key", told(tx.get(tree, b"").map(|v| v.is_some()))),
        ("get too long a key", told(tx.get(tree, &long).map(|v| v.is_some()))),
        ("delete the empty key", told(tx.del(tree, b""))),
        ("put the empty key", told(tx.put(tree, b"", b""))),
        ("put the empty key if it is new", told(tx.put_no_overwrite(tree, b"", b""))),
        ("put too long a key", told(tx.put(tree, &long, b""))),
        ("get a number of three bytes", told(tx.get(numbers, b"abc").map(|v| v.is_some()))),
        (
            "get many, out of order and one of three bytes",
            told(tx.get_many_with(numbers, &[&2_u64.to_ne_bytes()[..], &1_u64.to_ne_bytes(), b"abc"], |_, _| {
                Ok::<_, StorageError>(())
            })),
        ),
        ("open a tree with no name", told(tx.open_subdb("", DbFlags::DEFAULT).map(drop))),
        ("open a tree with too long a name", told(tx.open_subdb(&"x".repeat(1025), DbFlags::DEFAULT).map(drop))),
        ("open a tree with a reserved name", told(tx.open_subdb("\0a", DbFlags::DEFAULT).map(drop))),
        ("open a tree with a zero byte in its name", told(tx.open_subdb("a\0b", DbFlags::DEFAULT).map(drop))),
    ];
    let empty = tx.open_subdb("empty", DbFlags::DEFAULT).unwrap();
    let before = tx.commit().unwrap().txnid;
    let mut tx = store.begin_write().unwrap();
    tx.truncate(empty).unwrap();
    answers.push(("commits of emptying an empty tree", (tx.commit().unwrap().txnid - before).to_string()));
    answers
}

#[test]
fn the_simulator_answers_as_hardwood_does() {
    let dir = tempfile::tempdir().unwrap();
    let hardwood = answers(&HardwoodKvStore::open(dir.path(), false).unwrap());
    assert_eq!(answers(&SimKvStore::default()), hardwood);
}
