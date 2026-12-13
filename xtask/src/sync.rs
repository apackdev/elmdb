use std::path::Path;

use crate::rust_scan::{expand_use_trees, strip_cfg_test_items, strip_comments_and_strings};

/// v2 engine crates scanned by `check-sync` to keep direct locking outside `elmdb-storage::locks` explicit and audited.
pub(crate) const SYNC_CHECKED_CRATES: &[&str] = &[
    "elmdb",
    "elmdb-engine",
    "elmdb-hardwood",
    "elmdb-invalidation",
    "elmdb-os",
    "elmdb-projections",
    "elmdb-query",
    "elmdb-sim",
    "elmdb-storage",
    "elmdb-vec",
    "elmdb-wire",
];

/// Explicit allowlist of production `(file, allowed_primitives, why)` entries permitted to reference
/// raw `std`/`core` sync or thread-local primitives outside `elmdb-storage::locks`.
///
/// Unlike a whole-file exemption, any unlisted primitive added to one of these files (e.g. a new
/// `std::sync::Mutex` in `elmdb/src/db/mod.rs`) fails `check-sync`, and any allowlisted primitive no
/// longer referenced in that file is flagged as stale.
pub(crate) const UNMODELLED: &[(&str, &[&str], &str)] = &[
    (
        "elmdb/src/db/mod.rs",
        &["std::sync::atomic::AtomicU64"],
        "process-global monotonic NEXT_DB_ID / NEXT_STAGING_NONCE StdAtomicU64 counters (outside concurrency models)",
    ),
    (
        "elmdb/src/diagnostics.rs",
        &["std::sync::Mutex", "std::sync::atomic::AtomicU64", "std::sync::atomic::Ordering", "thread_local!"],
        "optional tracing span collector installed by host program, outside engine concurrency",
    ),
    (
        "elmdb/src/dump.rs",
        &["std::sync::atomic::AtomicU64", "std::sync::atomic::Ordering"],
        "process-global monotonic NEXT_DUMP_NONCE AtomicU64 counter for unique staging filenames",
    ),
    (
        "elmdb-engine/src/catalog.rs",
        &["std::sync::OnceLock"],
        "memoized TypeFieldLookup OnceLock cache derived purely from immutable TypeDef::fields and invalidated via &mut self",
    ),
    (
        "elmdb-projections/src/lib.rs",
        &["std::sync::atomic::AtomicBool", "std::sync::atomic::Ordering"],
        "caller-owned ExecBudgets query cancellation AtomicBool checked inside ScanBudget",
    ),
    (
        "elmdb-query/src/exec/mod.rs",
        &["std::sync::OnceLock", "std::sync::atomic::AtomicBool", "std::sync::atomic::Ordering"],
        "process-global LevenshteinAutomatonBuilder OnceLock cache and caller-owned query cancellation AtomicBool",
    ),
    (
        "elmdb-query/src/graph.rs",
        &["std::sync::atomic::AtomicBool", "std::sync::atomic::Ordering"],
        "caller-owned query cancellation AtomicBool checked inside iterative graph algorithms",
    ),
    (
        "elmdb-storage/src/failpoints.rs",
        &[
            "std::sync::Mutex",
            "std::sync::OnceLock",
            "std::sync::atomic::AtomicU64",
            "std::sync::atomic::Ordering",
            "thread_local!",
        ],
        "test-only failpoint harness registry (compiled out in default builds; must stay std so OnceLock stays valid across Loom/Shuttle runs)",
    ),
];

/// Fails on any production engine file referencing an unmodelled sync primitive not explicitly listed
/// for that file in `UNMODELLED`, or on any listed file/primitive that is now stale.
pub(crate) fn check_sync(root: &Path) -> Result<(), String> {
    let mut found: std::collections::BTreeMap<String, std::collections::BTreeSet<String>> =
        std::collections::BTreeMap::new();
    for crate_name in SYNC_CHECKED_CRATES {
        let source = root.join("crates").join(crate_name).join("src");
        if !source.is_dir() {
            continue;
        }
        for (rel, prims) in unmodelled_primitives_by_file(&source)? {
            let full = format!("{crate_name}/src/{rel}");
            if full == "elmdb-storage/src/locks.rs" {
                continue;
            }
            found.insert(full, prims);
        }
    }
    let mut listed: std::collections::BTreeMap<String, std::collections::BTreeSet<String>> =
        std::collections::BTreeMap::new();
    for (file, prims, _) in UNMODELLED {
        listed.insert((*file).to_owned(), prims.iter().map(|s| (*s).to_owned()).collect());
    }
    let mut unlisted: Vec<String> = Vec::new();
    let mut stale: Vec<String> = Vec::new();
    for (file, prims) in &found {
        match listed.get(file) {
            None => unlisted.push(format!("{file} ({:?})", prims.iter().collect::<Vec<_>>())),
            Some(allowed) => {
                let extra: Vec<_> = prims.difference(allowed).collect();
                if !extra.is_empty() {
                    unlisted.push(format!("{file} adds unallowlisted {extra:?}"));
                }
            }
        }
    }
    for (file, allowed) in &listed {
        match found.get(file) {
            None => stale.push(file.clone()),
            Some(prims) => {
                let unused: Vec<_> = allowed.difference(prims).collect();
                if !unused.is_empty() {
                    stale.push(format!("{file} no longer uses {unused:?}"));
                }
            }
        }
    }
    if unlisted.is_empty() && stale.is_empty() {
        return Ok(());
    }
    let mut message = String::new();
    if !unlisted.is_empty() {
        message += &format!(
            "these lock, wait or keep per-thread state outside elmdb-storage::locks: \
             {unlisted:?}; use elmdb-storage::locks primitives, or list the exact primitive in xtask's UNMODELLED with why\n"
        );
    }
    if !stale.is_empty() {
        message += &format!(
            "UNMODELLED lists files/primitives that no longer lock outside elmdb-storage::locks: {stale:?}; remove them\n"
        );
    }
    Err(message.trim_end().to_owned())
}

/// Maps each engine file (relative to `source`) with unmodelled sync/thread-local primitives to the
/// exact set of primitives found in its non-test code.
pub(crate) fn unmodelled_primitives_by_file(
    source: &Path,
) -> Result<std::collections::BTreeMap<String, std::collections::BTreeSet<String>>, String> {
    let mut found = std::collections::BTreeMap::new();
    for (relative, text) in engine_sync_files(source)? {
        let prims = unmodelled_sync_primitives(&text);
        if !prims.is_empty() {
            found.insert(relative, prims);
        }
    }
    Ok(found)
}

#[cfg(test)]
pub(crate) fn unmodelled_files(source: &Path) -> Result<std::collections::BTreeSet<String>, String> {
    Ok(unmodelled_primitives_by_file(source)?.into_keys().collect())
}

/// Engine source files scanned by `check-sync`: `tests/` directories, `*tests.rs` and `*model.rs` excepted
pub(crate) fn engine_sync_files(source: &Path) -> Result<Vec<(String, String)>, String> {
    let mut files = Vec::new();
    let mut pending = vec![source.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).map_err(|e| format!("{}: {e}", dir.display()))? {
            let path = entry.map_err(|e| e.to_string())?.path();
            let relative = path.strip_prefix(source).expect("under source").to_string_lossy().replace('\\', "/");
            if path.is_dir() {
                if relative != "tests" && !relative.ends_with("/tests") {
                    pending.push(path);
                }
                continue;
            }
            if !relative.ends_with(".rs") || relative.ends_with("tests.rs") || relative.ends_with("model.rs") {
                continue;
            }
            let text = std::fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
            files.push((relative, text));
        }
    }
    files.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(files)
}

/// Whether `source` reaches a lock, condition variable, one-shot/channel, raw std/core atomic, or
/// thread-local directly, across both single-line and multiline `use` statements, aliases, and direct paths.
/// Returns the exact set of unmodelled `std`/`core`/`parking_lot`/TLS synchronization primitives
/// referenced in the production (non-`#[cfg(test)]`) code of `source`.
pub(crate) fn unmodelled_sync_primitives(source: &str) -> std::collections::BTreeSet<String> {
    let code = strip_cfg_test_items(&strip_comments_and_strings(source));
    let uses = expand_use_trees(&code);
    let mut found = std::collections::BTreeSet::new();

    for p in &uses {
        if matches!(
            p.as_str(),
            "std::sync::Mutex"
                | "std::sync::Condvar"
                | "std::sync::RwLock"
                | "std::sync::Barrier"
                | "std::sync::Once"
                | "std::sync::OnceLock"
                | "std::sync::LazyLock"
                | "std::sync::mpsc"
                | "std::sync::*"
                | "std::sync::atomic"
                | "core::sync::atomic"
        ) || p.starts_with("std::sync::mpsc::")
            || p.starts_with("std::sync::atomic::")
            || p.starts_with("core::sync::atomic::")
            || p == "parking_lot"
            || p.starts_with("parking_lot::")
        {
            found.insert(p.clone());
        } else if p == "std::thread_local" {
            found.insert("thread_local!".to_owned());
        }
    }

    if uses.iter().any(|p| p == "std::sync" || p == "core::sync") {
        let mod_re = regex::Regex::new(
            r"\bsync\s*::\s*(Mutex|Condvar|RwLock|Barrier|Once|OnceLock|LazyLock|mpsc|atomic(?:\s*::\s*[A-Za-z0-9_]+)?)\b",
        )
        .expect("valid regex");
        for cap in mod_re.captures_iter(&code) {
            let item: String = cap[1].chars().filter(|c| !c.is_whitespace()).collect();
            found.insert(format!("std::sync::{item}"));
        }
    }

    let alias_re = regex::Regex::new(r"\buse\s+(?:::\s*)?(?:std|core)\s*::\s*sync\s+as\s+([A-Za-z_][A-Za-z0-9_]*)\b")
        .expect("valid regex");
    for cap in alias_re.captures_iter(&code) {
        let alias = regex::escape(&cap[1]);
        let pat = format!(
            r"\b{alias}\s*::\s*(Mutex|Condvar|RwLock|Barrier|Once|OnceLock|LazyLock|mpsc|atomic(?:\s*::\s*[A-Za-z0-9_]+)?)\b"
        );
        for m in regex::Regex::new(&pat).expect("valid regex").captures_iter(&code) {
            let item: String = m[1].chars().filter(|c| !c.is_whitespace()).collect();
            found.insert(format!("std::sync::{item}"));
        }
    }

    let direct_re = regex::Regex::new(
        r"\b(std|core)\s*::\s*sync\s*::\s*(Mutex|Condvar|RwLock|Barrier|Once|OnceLock|LazyLock|mpsc|atomic\s*::\s*[A-Za-z0-9_]+)\b",
    )
    .expect("valid regex");
    for cap in direct_re.captures_iter(&code) {
        let root = &cap[1];
        let item: String = cap[2].chars().filter(|c| !c.is_whitespace()).collect();
        found.insert(format!("{root}::sync::{item}"));
    }

    let parking_lot_re = regex::Regex::new(r"\bparking_lot\s*::\s*([A-Za-z0-9_]+)\b").expect("valid regex");
    for cap in parking_lot_re.captures_iter(&code) {
        found.insert(format!("parking_lot::{}", &cap[1]));
    }

    let thread_local_re = regex::Regex::new(r"\bthread_local\s*!").expect("valid regex");
    let sync_prefix_re =
        regex::Regex::new(r"(?:\belmdb_storage\s*::\s*locks\s*::\s*sync|\bcrate\s*::\s*locks\s*::\s*sync)\s*::\s*$")
            .expect("valid regex");
    if thread_local_re.find_iter(&code).any(|m| !sync_prefix_re.is_match(&code[..m.start()])) {
        found.insert("thread_local!".to_owned());
    }

    found
}

#[cfg(test)]
pub(crate) fn locks_outside_sync(source: &str) -> bool {
    !unmodelled_sync_primitives(source).is_empty()
}
