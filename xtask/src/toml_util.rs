pub(crate) fn strip_toml_comment(line: &str) -> &str {
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    for (idx, ch) in line.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        match ch {
            '\\' if in_double => escaped = true,
            '"' if !in_single => in_double = !in_double,
            '\'' if !in_double => in_single = !in_single,
            '#' if !in_single && !in_double => return &line[..idx],
            _ => {}
        }
    }
    line
}

/// Joins multiline TOML arrays (`[...]`) and inline tables (`{...}`) into single logical statements,
/// stripping `#` comments while respecting `'...'` and `"..."` string literals.
pub(crate) fn toml_logical_lines(manifest: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut buf = String::new();
    let mut depth = 0usize;
    for raw_line in manifest.lines() {
        let line = strip_toml_comment(raw_line).trim();
        if line.is_empty() {
            continue;
        }
        if depth == 0 && line.starts_with('[') && line.ends_with(']') {
            if !buf.is_empty() {
                out.push(std::mem::take(&mut buf));
            }
            out.push(line.to_owned());
            continue;
        }
        if !buf.is_empty() {
            buf.push(' ');
        }
        buf.push_str(line);

        let mut in_single = false;
        let mut in_double = false;
        let mut escaped = false;
        for ch in line.chars() {
            if escaped {
                escaped = false;
                continue;
            }
            match ch {
                '\\' if in_double => escaped = true,
                '"' if !in_single => in_double = !in_double,
                '\'' if !in_double => in_single = !in_single,
                '{' | '[' if !in_single && !in_double => depth += 1,
                '}' | ']' if !in_single && !in_double => depth = depth.saturating_sub(1),
                _ => {}
            }
        }
        if depth == 0 && !buf.is_empty() {
            out.push(std::mem::take(&mut buf));
        }
    }
    if !buf.is_empty() {
        out.push(buf);
    }
    out
}

/// Splits a dotted TOML key or table header body (without outer `[` / `]`) into unquoted segments,
/// respecting `'...'` and `"..."` quoted segments that contain dots (e.g. `target.'cfg(unix)'.dependencies`).
pub(crate) fn split_toml_key_segments(raw: &str) -> Vec<String> {
    let mut segs = Vec::new();
    let mut cur = String::new();
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    for ch in raw.chars() {
        if escaped {
            cur.push(ch);
            escaped = false;
            continue;
        }
        match ch {
            '\\' if in_double => escaped = true,
            '"' if !in_single => in_double = !in_double,
            '\'' if !in_double => in_single = !in_single,
            '.' if !in_single && !in_double => {
                let s = cur.trim().to_owned();
                if !s.is_empty() {
                    segs.push(s);
                }
                cur.clear();
            }
            _ => cur.push(ch),
        }
    }
    let s = cur.trim().to_owned();
    if !s.is_empty() {
        segs.push(s);
    }
    segs
}

/// Extracts all single- or double-quoted TOML string literals from `text`.
pub(crate) fn extract_toml_strings(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '"' || ch == '\'' {
            let quote = ch;
            let mut s = String::new();
            let mut escaped = false;
            for c in chars.by_ref() {
                if escaped {
                    s.push(c);
                    escaped = false;
                    continue;
                }
                if quote == '"' && c == '\\' {
                    escaped = true;
                    continue;
                }
                if c == quote {
                    break;
                }
                s.push(c);
            }
            out.push(s);
        }
    }
    out
}

pub(crate) fn parse_workspace_dependency_keys(manifest: &str) -> std::collections::BTreeSet<String> {
    let mut keys = std::collections::BTreeSet::new();
    let mut in_ws_deps = false;
    for line in toml_logical_lines(manifest) {
        if line.starts_with('[') && line.ends_with(']') {
            let segs = split_toml_key_segments(&line[1..line.len() - 1]);
            if segs.len() == 2 && segs[0] == "workspace" && segs[1] == "dependencies" {
                in_ws_deps = true;
            } else if segs.len() >= 3 && segs[0] == "workspace" && segs[1] == "dependencies" {
                keys.insert(segs[2].clone());
                in_ws_deps = false;
            } else {
                in_ws_deps = false;
            }
            continue;
        }
        if !in_ws_deps {
            continue;
        }
        if let Some((lhs, _)) = line.split_once('=')
            && let Some(first) = split_toml_key_segments(lhs).into_iter().next()
        {
            keys.insert(first);
        }
    }
    keys
}

pub(crate) fn parse_workspace_members(manifest: &str) -> Vec<String> {
    let mut in_ws = false;
    for line in toml_logical_lines(manifest) {
        if line.starts_with('[') && line.ends_with(']') {
            let segs = split_toml_key_segments(&line[1..line.len() - 1]);
            in_ws = segs.len() == 1 && segs[0] == "workspace";
            continue;
        }
        if !in_ws {
            continue;
        }
        if let Some((lhs, rhs)) = line.split_once('=')
            && lhs.trim() == "members"
        {
            return extract_toml_strings(rhs);
        }
    }
    Vec::new()
}

pub(crate) enum DepSection {
    Other,
    Table,
    Subtable(String),
}

pub(crate) fn classify_dep_section(header: &str) -> DepSection {
    let segs = split_toml_key_segments(&header[1..header.len() - 1]);
    let is_dep_kind = |s: &str| matches!(s, "dependencies" | "dev-dependencies" | "build-dependencies");
    match segs.as_slice() {
        [kind] if is_dep_kind(kind) => DepSection::Table,
        [kind, dep] if is_dep_kind(kind) => DepSection::Subtable(dep.clone()),
        [target, _, kind] if target == "target" && is_dep_kind(kind) => DepSection::Table,
        [target, _, kind, dep] if target == "target" && is_dep_kind(kind) => DepSection::Subtable(dep.clone()),
        _ => DepSection::Other,
    }
}

pub(crate) fn collect_used_workspace_deps(manifest: &str, used: &mut std::collections::BTreeSet<String>) {
    let ws_true_re = regex::Regex::new(r"\bworkspace\s*=\s*true\b").expect("valid regex");
    let pkg_re = regex::Regex::new(r#"\bpackage\s*=\s*(?:"([^"]+)"|'([^']+)')"#).expect("valid regex");
    let mut section = DepSection::Other;
    let mut sub_ws_true = false;
    let mut sub_pkg: Option<String> = None;

    let flush_subtable = |sec: &DepSection,
                          ws_true: &mut bool,
                          pkg: &mut Option<String>,
                          used: &mut std::collections::BTreeSet<String>| {
        if let DepSection::Subtable(dep_name) = sec
            && *ws_true
        {
            used.insert(dep_name.clone());
            if let Some(p) = pkg.take() {
                used.insert(p);
            }
        }
        *ws_true = false;
        *pkg = None;
    };

    for line in toml_logical_lines(manifest) {
        if line.starts_with('[') && line.ends_with(']') {
            flush_subtable(&section, &mut sub_ws_true, &mut sub_pkg, used);
            section = classify_dep_section(&line);
            continue;
        }
        let Some((lhs, rhs)) = line.split_once('=') else {
            continue;
        };
        let rhs = rhs.trim();
        match &section {
            DepSection::Other => {}
            DepSection::Table => {
                let segs = split_toml_key_segments(lhs);
                if segs.len() == 2 && segs[1] == "workspace" {
                    if rhs == "true" {
                        used.insert(segs[0].clone());
                    }
                } else if segs.len() == 1 && ws_true_re.is_match(rhs) {
                    used.insert(segs[0].clone());
                    if let Some(cap) = pkg_re.captures(rhs)
                        && let Some(m) = cap.get(1).or_else(|| cap.get(2))
                    {
                        used.insert(m.as_str().to_owned());
                    }
                }
            }
            DepSection::Subtable(_) => {
                let segs = split_toml_key_segments(lhs);
                if segs.len() == 1 && segs[0] == "workspace" && rhs == "true" {
                    sub_ws_true = true;
                } else if segs.len() == 1 && segs[0] == "package" {
                    sub_pkg = extract_toml_strings(rhs).into_iter().next();
                }
            }
        }
    }
    flush_subtable(&section, &mut sub_ws_true, &mut sub_pkg, used);
}

/// The lines of one table of a manifest: those after its header, up to the next table's
pub(crate) fn table<'a>(manifest: &'a str, header: &'a str) -> impl Iterator<Item = &'a str> {
    manifest.lines().skip_while(move |line| line.trim() != header).skip(1).take_while(|line| !line.starts_with('['))
}
