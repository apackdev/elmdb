use std::path::Path;

use crate::XTASK_SUBCOMMANDS;

/// Verifies that the exact same Shuttle concurrency model set appears in `.github/workflows/ci.yml`,
/// `.github/workflows/models.yml`, `.github/workflows/model-mutants.yml`, and `scripts/mutants-models.py`.
pub(crate) fn check_model_parity(root: &Path) -> Result<(), String> {
    let ci = std::fs::read_to_string(root.join(".github/workflows/ci.yml")).map_err(|e| format!("ci.yml: {e}"))?;
    let models =
        std::fs::read_to_string(root.join(".github/workflows/models.yml")).map_err(|e| format!("models.yml: {e}"))?;
    let model_mutants = std::fs::read_to_string(root.join(".github/workflows/model-mutants.yml"))
        .map_err(|e| format!("model-mutants.yml: {e}"))?;
    let script = std::fs::read_to_string(root.join("scripts/mutants-models.py"))
        .map_err(|e| format!("scripts/mutants-models.py: {e}"))?;
    verify_model_parity(&ci, &models, &model_mutants, &script)
}

pub(crate) fn verify_model_parity(ci: &str, models: &str, model_mutants: &str, script: &str) -> Result<(), String> {
    use std::collections::BTreeSet;

    // Normalize CRLF -> LF so Windows checkouts parse identically to Unix.
    let ci = ci.replace('\r', "");
    let models = models.replace('\r', "");
    let model_mutants = model_mutants.replace('\r', "");
    let script = script.replace('\r', "");

    // 1. Parse `(package, filter)` from ci.yml `shuttle:` job.
    let shuttle_start = ci.find("\n  shuttle:\n").ok_or("ci.yml missing shuttle job")?;
    let shuttle_rest = &ci[shuttle_start + 1..];
    let next_job_re = regex::Regex::new(r"\n  [a-zA-Z0-9_-]+:").expect("valid regex");
    let shuttle_end = next_job_re.find(&shuttle_rest[1..]).map_or(shuttle_rest.len(), |m| m.start() + 1);
    let shuttle_sec = &shuttle_rest[..shuttle_end];
    let cmd_re = regex::Regex::new(r"cargo test -p (\S+) --release --lib (\S+)").expect("valid regex");
    let ci_pairs: BTreeSet<(String, String)> =
        cmd_re.captures_iter(shuttle_sec).map(|c| (c[1].to_owned(), c[2].to_owned())).collect();

    // 2. Parse `(package, filter)` and normalized names from models.yml `shuttle:` matrix.
    let matrix_re =
        regex::Regex::new(r"\{\s*name:\s*([a-z0-9_-]+),\s*package:\s*([a-z0-9_-]+),\s*filter:\s*([a-z0-9_:]+)\s*\}")
            .expect("valid regex");
    let mut models_pairs = BTreeSet::new();
    let mut models_names = BTreeSet::new();
    for cap in matrix_re.captures_iter(&models) {
        models_names.insert(cap[1].replace('-', "_"));
        models_pairs.insert((cap[2].to_owned(), cap[3].to_owned()));
    }

    // 3. Parse `(package, filter)` and keys from `scripts/mutants-models.py` `MODELS = { ... }`.
    let py_start = script.find("MODELS = {").ok_or("mutants-models.py missing MODELS dict")?;
    let py_end = script[py_start..].find("\n}\n").ok_or("mutants-models.py missing closing } for MODELS")?;
    let py_block = &script[py_start..py_start + py_end];
    let py_re = regex::Regex::new(r#""([a-z0-9_]+)"\s*:\s*\(\s*"[^"]+"\s*,\s*"([a-z0-9_-]+)"\s*,\s*"([a-z0-9_:]+)""#)
        .expect("valid regex");
    let mut py_pairs = BTreeSet::new();
    let mut py_names = BTreeSet::new();
    for cap in py_re.captures_iter(py_block) {
        py_names.insert(cap[1].to_owned());
        py_pairs.insert((cap[2].to_owned(), cap[3].to_owned()));
    }

    // 4. Parse `options: [...]` and `model: [...]` from `.github/workflows/model-mutants.yml`.
    let opt_re = regex::Regex::new(r"options:\s*\[([^\]]+)\]").expect("valid regex");
    let mm_opts: BTreeSet<String> =
        opt_re.captures(&model_mutants).ok_or("model-mutants.yml missing workflow_dispatch options")?[1]
            .split(',')
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty() && s != "all")
            .collect();
    let mat_re = regex::Regex::new(r"model:\s*\[([^\]]+)\]").expect("valid regex");
    let mm_matrix: BTreeSet<String> =
        mat_re.captures(&model_mutants).ok_or("model-mutants.yml missing matrix.model")?[1]
            .split(',')
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .collect();

    if ci_pairs.is_empty() {
        return Err("ci.yml shuttle job parsed 0 models".to_owned());
    }
    let mut errs = Vec::new();
    if ci_pairs != models_pairs {
        errs.push(format!("ci.yml ({ci_pairs:?}) != models.yml ({models_pairs:?})"));
    }
    if ci_pairs != py_pairs {
        errs.push(format!("ci.yml ({ci_pairs:?}) != scripts/mutants-models.py ({py_pairs:?})"));
    }
    if py_names != models_names {
        errs.push(format!("mutants-models.py names ({py_names:?}) != models.yml names ({models_names:?})"));
    }
    if py_names != mm_opts {
        errs.push(format!("mutants-models.py ({py_names:?}) != model-mutants.yml options ({mm_opts:?})"));
    }
    if py_names != mm_matrix {
        errs.push(format!("mutants-models.py ({py_names:?}) != model-mutants.yml matrix ({mm_matrix:?})"));
    }
    if errs.is_empty() { Ok(()) } else { Err(format!("concurrency model list mismatch:\n  {}", errs.join("\n  "))) }
}

/// Verifies every repo-relative file path and `cargo xtask <cmd>` cited in active v2 documentation
/// (`CLAUDE.md` and `docs/**/*.md` excluding legacy v1 archives/roadmaps/evidence/design logs)
/// actually exists in the repository.
pub(crate) fn check_docs(root: &Path) -> Result<(), String> {
    const LEGACY_V1_DOCS: &[&str] = &[
        "docs/architecture/design.md",
        "docs/architecture/engine.md",
        "docs/architecture/format.md",
        "docs/architecture/schema.md",
        "docs/architecture/search.md",
    ];
    let mut files = Vec::new();
    let claude = root.join("CLAUDE.md");
    if claude.is_file() {
        files.push(claude);
    }
    let docs_dir = root.join("docs");
    if docs_dir.is_dir() {
        let mut pending = vec![docs_dir];
        while let Some(dir) = pending.pop() {
            for entry in std::fs::read_dir(&dir).map_err(|e| format!("{}: {e}", dir.display()))? {
                let p = entry.map_err(|e| e.to_string())?.path();
                let rel = p.strip_prefix(root).expect("under root").to_string_lossy().replace('\\', "/");
                if p.is_dir() {
                    if matches!(rel.as_str(), "docs/archive" | "docs/roadmap" | "docs/reviews") {
                        continue;
                    }
                    pending.push(p);
                } else if p.extension().is_some_and(|e| e == "md") {
                    if LEGACY_V1_DOCS.contains(&rel.as_str()) {
                        continue;
                    }
                    if rel.starts_with("docs/evidence/")
                        && rel != "docs/evidence/scale-baseline-v2.md"
                        && rel != "docs/evidence/v1-vs-v2-performance.md"
                    {
                        continue;
                    }
                    files.push(p);
                }
            }
        }
    }
    files.sort();
    let mut problems = Vec::new();
    for path in files {
        let rel = path.strip_prefix(root).expect("under root").to_string_lossy().replace('\\', "/");
        let text = std::fs::read_to_string(&path).map_err(|e| format!("{rel}: {e}"))?;
        for prob in find_broken_doc_refs(root, &rel, &text) {
            problems.push(prob);
        }
    }
    if problems.is_empty() { Ok(()) } else { Err(format!("stale doc references found:\n  {}", problems.join("\n  "))) }
}

pub(crate) fn find_broken_doc_refs(root: &Path, doc_rel: &str, text: &str) -> Vec<String> {
    let mut problems = Vec::new();
    let code_span_re = regex::Regex::new(r"`([^`\n]+)`").expect("valid regex");
    let md_link_re = regex::Regex::new(r"\[[^\]]+\]\(([^)\s]+)\)").expect("valid regex");
    let xtask_cmd_re = regex::Regex::new(r"\bcargo\s+xtask\s+([a-z][a-z0-9-]*)").expect("valid regex");
    let path_re = regex::Regex::new(r"^(crates|packages|scripts|docs|xtask|fuzz|\.github|\.cargo)/[A-Za-z0-9_./\-]+$")
        .expect("valid regex");
    let doc_dir = root.join(doc_rel).parent().map_or_else(|| root.to_path_buf(), Path::to_path_buf);

    let mut in_fence = false;
    for (idx, line) in text.lines().enumerate() {
        let line_no = idx + 1;
        let trimmed = line.trim_start();
        if trimmed.starts_with("```") {
            in_fence = !in_fence;
            continue;
        }
        // Check `cargo xtask <cmd>` both inside and outside fenced code blocks.
        for cap in xtask_cmd_re.captures_iter(line) {
            let cmd = &cap[1];
            if !XTASK_SUBCOMMANDS.contains(&cmd) {
                problems.push(format!("{doc_rel}:{line_no}: unknown `cargo xtask {cmd}`"));
            }
        }
        if in_fence {
            continue;
        }
        for cap in code_span_re.captures_iter(line) {
            let span = cap[1].trim();
            // Strip optional `:line` / `:line-line` suffix (e.g. `crates/elmdb/src/db/mod.rs:42`).
            let candidate = span.split(':').next().unwrap_or(span).trim_end_matches('/');
            if candidate.contains('*') || candidate.contains('{') || candidate.contains('<') {
                continue;
            }
            if path_re.is_match(candidate) && !root.join(candidate).exists() {
                problems.push(format!("{doc_rel}:{line_no}: referenced path `{candidate}` does not exist"));
            }
        }
        for cap in md_link_re.captures_iter(line) {
            let target = cap[1].trim();
            if target.starts_with("http://")
                || target.starts_with("https://")
                || target.starts_with("mailto:")
                || target.starts_with('#')
            {
                continue;
            }
            let file_part = target.split('#').next().unwrap_or(target).trim_end_matches('/');
            if file_part.is_empty() || file_part.contains('*') || file_part.contains('<') {
                continue;
            }
            if !doc_dir.join(file_part).exists() {
                problems.push(format!("{doc_rel}:{line_no}: broken relative link `{target}`"));
            }
        }
    }
    problems
}
