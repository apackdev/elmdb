use std::path::Path;

use crate::rust_scan::{strip_cfg_test_items, strip_comments_and_strings};

/// Fails on any non-test Rust source under `crates/` that reintroduces `.commit_raw()` /
/// `::commit_raw` or invokes raw `mdb_txn_commit`: all v3 writes commit exclusively through
/// `KvWrite::commit` backed by `elmdb-hardwood`.
pub(crate) fn check_commits(root: &Path) -> Result<(), String> {
    let crates_dir = root.join("crates");
    let found = commits_outside(&crates_dir)?;
    let raw_ffi = mdb_txn_commit_outside(&crates_dir)?;
    if found.is_empty() && raw_ffi.is_empty() {
        return Ok(());
    }
    let mut msg = String::new();
    if !found.is_empty() {
        msg += &format!("these call commit_raw() under crates/: {found:?}; commit through KvWrite::commit\n");
    }
    if !raw_ffi.is_empty() {
        msg += &format!(
            "these invoke mdb_txn_commit under crates/: {raw_ffi:?}; LMDB is removed, commit through KvWrite::commit\n"
        );
    }
    Err(msg.trim_end().to_owned())
}

/// Lines across `crates/` (tests aside) that invoke `.commit_raw(` or `::commit_raw`.
pub(crate) fn commits_outside(crates_dir: &Path) -> Result<Vec<String>, String> {
    let mut found = Vec::new();
    let mut pending = vec![crates_dir.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).map_err(|e| format!("{}: {e}", dir.display()))? {
            let path = entry.map_err(|e| e.to_string())?.path();
            let relative = path.strip_prefix(crates_dir).expect("under crates").to_string_lossy().replace('\\', "/");
            if path.is_dir() {
                if !relative.ends_with("/tests") && relative != "tests" {
                    pending.push(path);
                }
                continue;
            }
            if !relative.ends_with(".rs") || relative.ends_with("tests.rs") {
                continue;
            }
            let text = std::fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
            let stripped = strip_comments_and_strings(&text);
            for line in commit_lines(&stripped) {
                found.push(format!("{relative}:{line}"));
            }
        }
    }
    found.sort();
    Ok(found)
}

/// Verifies `mdb_txn_commit` never appears anywhere in `crates/` (LMDB has been removed).
pub(crate) fn mdb_txn_commit_outside(crates_dir: &Path) -> Result<Vec<String>, String> {
    let mut found = Vec::new();
    let mut pending = vec![crates_dir.to_path_buf()];
    let commit_re = regex::Regex::new(r"\bmdb_txn_commit\b").expect("valid regex");
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).map_err(|e| format!("{}: {e}", dir.display()))? {
            let path = entry.map_err(|e| e.to_string())?.path();
            let relative = path.strip_prefix(crates_dir).expect("under crates").to_string_lossy().replace('\\', "/");
            if path.is_dir() {
                if !relative.ends_with("/tests") && relative != "tests" {
                    pending.push(path);
                }
                continue;
            }
            if !relative.ends_with(".rs") || relative.ends_with("tests.rs") {
                continue;
            }
            let text = std::fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
            let code = strip_cfg_test_items(&strip_comments_and_strings(&text));
            for m in commit_re.find_iter(&code) {
                let line = 1 + code[..m.start()].bytes().filter(|&b| b == b'\n').count();
                found.push(format!("{relative}:{line}"));
            }
        }
    }
    found.sort();
    Ok(found)
}

/// Bans bare `Vec<...>` parameter types in `#[napi]`-annotated functions inside `crates/elmdb-node/src/`
/// because napi-rs auto-extracts `Vec<T>` before panic/health guards and without sparse-array /
/// `new Array(0xffffffff)` OOM protection. All collection parameters must use `Unknown<'_>` + `extract_bounded_array`.
pub(crate) fn check_napi_vecs(root: &Path) -> Result<(), String> {
    let dir = root.join("crates/elmdb-node/src");
    let mut violations = Vec::new();
    let mut pending = vec![dir];
    while let Some(cur) = pending.pop() {
        for entry in std::fs::read_dir(&cur).map_err(|e| format!("{}: {e}", cur.display()))? {
            let path = entry.map_err(|e| e.to_string())?.path();
            if path.is_dir() {
                pending.push(path);
                continue;
            }
            if path.extension().and_then(|s| s.to_str()) != Some("rs") {
                continue;
            }
            let source = std::fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
            let relative = path.strip_prefix(root).unwrap_or(&path).to_string_lossy().replace('\\', "/");
            for line in napi_vec_param_lines(&source) {
                violations.push(format!("{relative}:{line}"));
            }
        }
    }
    violations.sort();
    if violations.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "bare `Vec<...>` parameter in `#[napi]` function (use `Unknown<'_>` + `extract_bounded_array`):\n  {}",
            violations.join("\n  ")
        ))
    }
}

pub(crate) fn napi_vec_param_lines(source: &str) -> Vec<usize> {
    let code = strip_comments_and_strings(source);
    let napi_re = regex::Regex::new(r"#\s*\[\s*napi\b").expect("valid regex");
    let fn_re = regex::Regex::new(r"\bfn\s+[A-Za-z_][A-Za-z0-9_]*\s*(?:<[^>]*>\s*)?\(").expect("valid regex");
    let vec_re = regex::Regex::new(r"\bVec\s*<").expect("valid regex");
    let bytes = code.as_bytes();
    let mut found = Vec::new();

    for m in napi_re.find_iter(&code) {
        // Advance past the `#[napi...]` attribute brackets.
        let mut i = m.start();
        let mut depth = 0usize;
        while i < bytes.len() {
            match bytes[i] {
                b'[' => depth += 1,
                b']' => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        i += 1;
                        break;
                    }
                }
                _ => {}
            }
            i += 1;
        }
        // Skip whitespace, additional attributes (`#[...]`), `pub(...)`, `async`, `unsafe`.
        let rest = &code[i..];
        let mut j = 0usize;
        loop {
            while j < rest.len() && rest.as_bytes()[j].is_ascii_whitespace() {
                j += 1;
            }
            if rest[j..].starts_with('#') {
                let mut d = 0usize;
                while j < rest.len() {
                    match rest.as_bytes()[j] {
                        b'[' => d += 1,
                        b']' => {
                            d = d.saturating_sub(1);
                            if d == 0 {
                                j += 1;
                                break;
                            }
                        }
                        _ => {}
                    }
                    j += 1;
                }
                continue;
            }
            if rest[j..].starts_with("pub") {
                j += 3;
                while j < rest.len() && rest.as_bytes()[j].is_ascii_whitespace() {
                    j += 1;
                }
                if rest[j..].starts_with('(') {
                    let mut d = 0usize;
                    while j < rest.len() {
                        match rest.as_bytes()[j] {
                            b'(' => d += 1,
                            b')' => {
                                d = d.saturating_sub(1);
                                if d == 0 {
                                    j += 1;
                                    break;
                                }
                            }
                            _ => {}
                        }
                        j += 1;
                    }
                }
                continue;
            }
            if rest[j..].starts_with("async") && rest.as_bytes().get(j + 5).is_some_and(u8::is_ascii_whitespace) {
                j += 5;
                continue;
            }
            if rest[j..].starts_with("unsafe") && rest.as_bytes().get(j + 6).is_some_and(u8::is_ascii_whitespace) {
                j += 6;
                continue;
            }
            break;
        }
        let Some(fn_m) = fn_re.find(&rest[j..]) else {
            continue;
        };
        if fn_m.start() != 0 {
            continue;
        }
        // Scan balanced parameter list `(...)`.
        let open_paren = i + j + fn_m.end() - 1;
        let mut p = open_paren;
        let mut pdepth = 0usize;
        let mut close_paren = open_paren;
        while p < bytes.len() {
            match bytes[p] {
                b'(' => pdepth += 1,
                b')' => {
                    pdepth = pdepth.saturating_sub(1);
                    if pdepth == 0 {
                        close_paren = p;
                        break;
                    }
                }
                _ => {}
            }
            p += 1;
        }
        let params = &code[open_paren..=close_paren];
        if let Some(vm) = vec_re.find(params) {
            let abs = open_paren + vm.start();
            let line = 1 + code[..abs].bytes().filter(|&b| b == b'\n').count();
            found.push(line);
        }
    }
    found
}

/// 1-based line numbers in `source` that invoke `.commit_raw(` or reference `::commit_raw`.
pub(crate) fn commit_lines(source: &str) -> Vec<usize> {
    let code = strip_comments_and_strings(source);
    let re = regex::Regex::new(r"(?:\.\s*(commit_raw)\s*\(|::\s*(commit_raw)\b)").expect("valid regex");
    re.captures_iter(&code)
        .filter_map(|cap| cap.get(1).or_else(|| cap.get(2)))
        .map(|m| 1 + code[..m.start()].bytes().filter(|&b| b == b'\n').count())
        .collect()
}
