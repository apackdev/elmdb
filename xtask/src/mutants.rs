use std::path::{Path, PathBuf};
use std::process::Command;

/// A `// mutant-skip: PATTERN` comment, ` (as above)` for a reason given by the one before it. Its reason follows it, as a comment
pub(crate) const MUTANT_SKIP: &str = "// mutant-skip: ";

/// The configuration cargo-mutants reads by default, which is committed and names no line
pub(crate) const CONFIG: &str = ".cargo/mutants.toml";
/// The one a run reads, relative to the workspace root: `CONFIG` with the comments' exclusions, never committed
pub(crate) const DERIVED_CONFIG: &str = "target/mutants.toml";

/// One `// mutant-skip:` comment: the file and line it is on, and the `exclude_re` it makes, which names the first
/// line after it that isn't a comment
#[derive(Debug, PartialEq)]
pub(crate) struct Skip {
    pub(crate) path: String,
    pub(crate) line: usize,
    pub(crate) pattern: String,
}

/// A file's `// mutant-skip:` comments, in line order
pub(crate) fn skips_in(path: &str, source: &str) -> Result<Vec<Skip>, String> {
    let lines: Vec<&str> = source.lines().collect();
    let mut skips = Vec::new();
    for (at, line) in lines.iter().enumerate() {
        let Some(pattern) = line.trim_start().strip_prefix(MUTANT_SKIP) else { continue };
        let pattern = pattern.strip_suffix(" (as above)").unwrap_or(pattern);
        let code = lines[at..]
            .iter()
            .position(|l| !l.trim_start().starts_with("//") && !l.trim().is_empty())
            .ok_or_else(|| format!("{path}:{}: a mutant-skip with no code after it", at + 1))?;
        skips.push(Skip {
            path: path.to_owned(),
            line: at + 1,
            pattern: format!("{path}:{}:.*{pattern}", at + code + 1),
        });
    }
    Ok(skips)
}

/// Every crate's `// mutant-skip:` comments, in file and line order
pub(crate) fn skips(root: &Path) -> Result<Vec<Skip>, String> {
    fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), String> {
        for entry in std::fs::read_dir(dir).map_err(|e| format!("{}: {e}", dir.display()))? {
            let path = entry.map_err(|e| e.to_string())?.path();
            if path.is_dir() {
                rust_files(&path, out)?;
            } else if path.extension().is_some_and(|e| e == "rs") {
                out.push(path);
            }
        }
        Ok(())
    }
    let crates = root.join("crates");
    let mut files = Vec::new();
    for entry in std::fs::read_dir(&crates).map_err(|e| format!("{}: {e}", crates.display()))? {
        let source = entry.map_err(|e| e.to_string())?.path().join("src");
        if source.is_dir() {
            rust_files(&source, &mut files)?;
        }
    }
    files.sort();
    let mut found = Vec::new();
    for file in files {
        let text = std::fs::read_to_string(&file).map_err(|e| format!("{}: {e}", file.display()))?;
        let path = file.strip_prefix(root).map_err(|e| e.to_string())?.to_string_lossy().replace('\\', "/");
        found.extend(skips_in(&path, &text)?);
    }
    Ok(found)
}

/// Where `exclude_re`'s list starts in the configuration's text, and where the line closing it does
pub(crate) fn exclude_re_list(text: &str) -> Result<(usize, usize), String> {
    let start = 1 + text.find("\nexclude_re = [").ok_or(format!("no exclude_re list in {CONFIG}"))?;
    let end = text[start..].find("\n]").ok_or("exclude_re's list doesn't close")?;
    Ok((start, start + end + 1))
}

/// Whether a committed `exclude_re` names a line, as `file.rs:12:` or `file.rs:(12|34):`: a line's number in a
/// committed file is rewritten by every edit above the line, and two branches that each make one conflict in it
pub(crate) fn names_a_line(pattern: &str) -> bool {
    pattern.match_indices(".rs:").any(|(at, found)| {
        pattern[at + found.len()..].trim_start_matches('(').starts_with(|c: char| c.is_ascii_digit())
    })
}

/// What a committed `exclude_re` that names a line is refused with
pub(crate) fn line_named(pattern: &str) -> String {
    format!(
        "{CONFIG}: the exclude_re {pattern:?} names a line, which every edit above that line would move; remove it, \
         and excuse the mutant with a `// mutant-skip:` comment above its line"
    )
}

/// The configuration a run reads: the committed one's text with each comment's exclusion at the end of `exclude_re`.
/// A committed pattern that names a line is refused here too, so a run never reads one: a list of them kept through
/// a merge would excuse whatever sits on its lines now
pub(crate) fn with_skips(text: &str, skips: &[Skip]) -> Result<String, String> {
    let (start, close) = exclude_re_list(text)?;
    if let Some(pattern) = exclude_res(text)?.iter().find(|pattern| names_a_line(pattern)) {
        return Err(line_named(pattern));
    }
    let last = text[start..close].lines().map(str::trim).rfind(|line| !line.is_empty() && !line.starts_with('#'));
    if last.is_some_and(|line| !line.ends_with(',')) {
        return Err(format!(
            "exclude_re's last pattern in {CONFIG} has no comma after it, which the patterns written after it need"
        ));
    }
    let mut derived = format!(
        "# Written by `cargo xtask mutant-exclusions` and never committed: {CONFIG}, and at the end of its\n\
         # exclude_re a pattern for each `// mutant-skip:` comment in the source. Edit those, not this.\n\n{}",
        &text[..close]
    );
    for skip in skips {
        derived += &format!("    \"{}\",\n", skip.pattern.replace('\\', "\\\\").replace('"', "\\\""));
    }
    Ok(derived + &text[close..])
}

pub(crate) fn mutant_exclusions(root: &Path) -> Result<(), String> {
    let config = root.join(CONFIG);
    let text = std::fs::read_to_string(&config).map_err(|e| format!("{}: {e}", config.display()))?;
    let derived = root.join(DERIVED_CONFIG);
    let written = |e: std::io::Error| format!("{}: {e}", derived.display());
    std::fs::create_dir_all(derived.parent().expect("a file in target/")).map_err(written)?;
    std::fs::write(&derived, with_skips(&text, &skips(root)?)?).map_err(written)?;
    // The path alone, for `--config "$(cargo xtask mutant-exclusions)"` and for `scripts/mutants-in-diff.py`
    println!("{}", derived.display());
    Ok(())
}

pub(crate) fn check_mutant_exclusions(root: &Path) -> Result<(), String> {
    let config = root.join(CONFIG);
    let text = std::fs::read_to_string(&config).map_err(|e| format!("{}: {e}", config.display()))?;
    // Every mutant, the configuration's exclusions and globs not applied, so each exclusion is tried against them all;
    // uncoloured, since CI's `CARGO_TERM_COLOR=always` would wrap each name's parts in escapes no pattern matches
    let output = Command::new("cargo")
        .args(["mutants", "--list", "--no-config", "--colors", "never"])
        .current_dir(root)
        .output()
        .map_err(|e| {
            format!("cargo mutants --list: {e}; install cargo-mutants, as .github/workflows/mutants.yml pins it")
        })?;
    if !output.status.success() {
        return Err(format!("cargo mutants --list failed: {}", String::from_utf8_lossy(&output.stderr).trim()));
    }
    let listed = String::from_utf8(output.stdout).map_err(|e| e.to_string())?;
    let mutants: Vec<&str> = listed.lines().filter(|line| !line.is_empty()).collect();
    if mutants.is_empty() {
        return Err("cargo mutants --list listed no mutants, so no exclusion could be tried".to_owned());
    }
    let skips = skips(root)?;
    let stale = stale_exclusions(&exclude_res(&text)?, &skips, &mutants)?;
    if !stale.is_empty() {
        return Err(stale.join("\n"));
    }
    // What a run reads has to be writable from this text, which no run in this job would otherwise find out
    with_skips(&text, &skips).map(|_| ())
}

/// What is wrong with the exclusions, given every mutant cargo-mutants lists: a committed `exclude_re` that names a
/// line, or one that matches no mutant, and a `// mutant-skip:` comment whose pattern matches no mutant of the line
/// under it
pub(crate) fn stale_exclusions(committed: &[String], skips: &[Skip], mutants: &[&str]) -> Result<Vec<String>, String> {
    let matches_none = |pattern: &str| -> Result<bool, String> {
        let pattern = regex::Regex::new(pattern).map_err(|e| format!("exclusion {pattern:?}: {e}"))?;
        Ok(!mutants.iter().any(|mutant| pattern.is_match(mutant)))
    };
    let mut stale = Vec::new();
    for pattern in committed {
        if names_a_line(pattern) {
            stale.push(line_named(pattern));
        } else if matches_none(pattern)? {
            stale.push(format!(
                "{CONFIG}: the exclude_re {pattern:?} matches none of the {} mutants listed; name the mutant as \
                 `cargo mutants --list --no-config` does now, or remove it",
                mutants.len()
            ));
        }
    }
    for skip in skips {
        // A comment excuses mutants of the line under it. One whose pattern matches a mutant of any other line
        // holds an operator where it meant a character, a `|` above all, which with nothing on one side of it
        // matches every mutant there is: no mutant is then tested, and nothing fails
        let own = skip.pattern.splitn(3, ':').take(2).collect::<Vec<_>>().join(":") + ":";
        let pattern = regex::Regex::new(&skip.pattern).map_err(|e| format!("exclusion {:?}: {e}", skip.pattern))?;
        if let Some(other) = mutants.iter().find(|mutant| pattern.is_match(mutant) && !mutant.starts_with(&own)) {
            stale.push(format!(
                "{}:{}: this `// mutant-skip:` excuses {:?}, which matches a mutant of another line, {other:?}: a \
                 character of the mutant's name that is an operator in a pattern, such as `|`, `(` or `+`, takes a \
                 backslash before it",
                skip.path, skip.line, skip.pattern
            ));
            continue;
        }
        if matches_none(&skip.pattern)? {
            stale.push(format!(
                "{}:{}: this `// mutant-skip:` excuses {:?}, which matches none of the {} mutants listed: the line \
                 under it holds no such mutant; move the comment to directly above the line its mutant is on now, \
                 or remove it",
                skip.path,
                skip.line,
                skip.pattern,
                mutants.len()
            ));
        }
    }
    Ok(stale)
}

/// The patterns of `exclude_re`, each a TOML basic string on a line of its own as the file writes them; an empty list
/// is an error, since that is a file this no longer reads
pub(crate) fn exclude_res(text: &str) -> Result<Vec<String>, String> {
    let (start, close) = exclude_re_list(text)?;
    let mut patterns = Vec::new();
    for line in text[start..close].lines().skip(1).map(str::trim) {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let quoted = line.strip_suffix(',').unwrap_or(line);
        let inner = quoted
            .strip_prefix('"')
            .and_then(|l| l.strip_suffix('"'))
            .ok_or_else(|| format!("exclude_re holds a line this doesn't read: {line}"))?;
        patterns.push(inner.replace("\\\\", "\\").replace("\\\"", "\""));
    }
    if patterns.is_empty() {
        return Err(format!("exclude_re in {CONFIG} holds no pattern this could read"));
    }
    Ok(patterns)
}
