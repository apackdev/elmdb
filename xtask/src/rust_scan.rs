/// Replaces comments (`//`, nested `/* ... */`) and string/char literal bodies with spaces while preserving every
/// newline so byte offsets map 1-to-1 to original line numbers
pub(crate) fn strip_comments_and_strings(source: &str) -> String {
    let bytes = source.as_bytes();
    let len = bytes.len();
    let mut out = String::with_capacity(len);
    let mut i = 0;
    while i < len {
        // Line comment: keep the terminating newline
        if bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'/' {
            while i < len && bytes[i] != b'\n' {
                out.push(' ');
                i += 1;
            }
            continue;
        }
        // Nested block comment: keep every newline inside
        if bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            out.push_str("  ");
            i += 2;
            let mut depth = 1usize;
            while i < len && depth > 0 {
                if bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
                    depth += 1;
                    out.push_str("  ");
                    i += 2;
                } else if bytes[i] == b'*' && i + 1 < len && bytes[i + 1] == b'/' {
                    depth -= 1;
                    out.push_str("  ");
                    i += 2;
                } else {
                    out.push(if bytes[i] == b'\n' { '\n' } else { ' ' });
                    i += 1;
                }
            }
            continue;
        }
        // Raw string literal: r"...", r#"..."#, br#"..."#, cr#"..."#
        let raw_start = if bytes[i] == b'r' {
            Some(i)
        } else if (bytes[i] == b'b' || bytes[i] == b'c') && i + 1 < len && bytes[i + 1] == b'r' {
            Some(i + 1)
        } else {
            None
        };
        if let Some(r_pos) = raw_start {
            let prev_is_ident = i > 0 && (bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
            if !prev_is_ident {
                let mut j = r_pos + 1;
                while j < len && bytes[j] == b'#' {
                    j += 1;
                }
                if j < len && bytes[j] == b'"' {
                    let hashes = j - (r_pos + 1);
                    for _ in i..=j {
                        out.push(' ');
                    }
                    i = j + 1;
                    while i < len {
                        if bytes[i] == b'"' && i + hashes < len && bytes[i + 1..=i + hashes].iter().all(|&b| b == b'#')
                        {
                            for _ in 0..=hashes {
                                out.push(' ');
                            }
                            i += hashes + 1;
                            break;
                        }
                        out.push(if bytes[i] == b'\n' { '\n' } else { ' ' });
                        i += 1;
                    }
                    continue;
                }
            }
        }
        // Standard string literal: "..."
        if bytes[i] == b'"' {
            out.push('"');
            i += 1;
            while i < len {
                if bytes[i] == b'\\' && i + 1 < len {
                    out.push(' ');
                    out.push(if bytes[i + 1] == b'\n' { '\n' } else { ' ' });
                    i += 2;
                } else if bytes[i] == b'"' {
                    out.push('"');
                    i += 1;
                    break;
                } else {
                    out.push(if bytes[i] == b'\n' { '\n' } else { ' ' });
                    i += 1;
                }
            }
            continue;
        }
        // Char literal (must not consume Rust lifetimes like `'a` or `'static`)
        if bytes[i] == b'\''
            && let Some(end) = char_literal_end(source, i)
        {
            for b in &bytes[i..end] {
                out.push(if *b == b'\n' { '\n' } else { ' ' });
            }
            i = end;
            continue;
        }
        let ch = source[i..].chars().next().expect("valid utf-8 boundary");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// If `source[start..]` begins a Rust char literal (`'x'`, `'\''`, `'\n'`, `'\x7f'`, `'\u{1234}'`), returns the byte
/// index just past its closing quote; lifetimes (`'a`, `'static`) return `None`
pub(crate) fn char_literal_end(source: &str, start: usize) -> Option<usize> {
    let rest = &source[start + 1..];
    if let Some(escaped) = rest.strip_prefix('\\') {
        let mut chars = escaped.char_indices();
        let (_, first) = chars.next()?;
        let after_escape = match first {
            'u' => {
                let close = escaped.find('}')?;
                close + 1
            }
            'x' => {
                // \xHH
                let (_, _) = chars.next()?;
                let (idx, ch) = chars.next()?;
                idx + ch.len_utf8()
            }
            _ => first.len_utf8(),
        };
        if escaped[after_escape..].starts_with('\'') {
            return Some(start + 1 + 1 + after_escape + 1);
        }
        None
    } else {
        let mut chars = rest.chars();
        let ch = chars.next()?;
        if ch != '\'' && ch != '\n' && chars.next() == Some('\'') {
            return Some(start + 1 + ch.len_utf8() + 1);
        }
        None
    }
}

/// Expands every `use ...;` statement in comment- and string-stripped Rust code into normalized full paths (such as
/// `std::sync::Mutex`, `std::sync::atomic::AtomicBool`, `std::thread::spawn`), handling multiline braced groups
pub(crate) fn expand_use_trees(code: &str) -> Vec<String> {
    fn split_top_level(text: &str) -> Vec<&str> {
        let mut parts = Vec::new();
        let mut depth = 0usize;
        let mut start = 0;
        for (idx, ch) in text.char_indices() {
            match ch {
                '{' => depth += 1,
                '}' => depth = depth.saturating_sub(1),
                ',' if depth == 0 => {
                    parts.push(&text[start..idx]);
                    start = idx + 1;
                }
                _ => {}
            }
        }
        parts.push(&text[start..]);
        parts
    }

    fn expand(prefix: &str, tree: &str, out: &mut Vec<String>) {
        let tree = tree.trim();
        if tree.is_empty() {
            return;
        }
        if let Some(open) = tree.find('{')
            && let Some(close) = tree.rfind('}')
            && close > open
        {
            let head: String = tree[..open].chars().filter(|c| !c.is_whitespace()).collect();
            let head = head.trim_start_matches("::").trim_end_matches("::");
            let next_prefix = match (prefix.is_empty(), head.is_empty()) {
                (true, _) => head.to_owned(),
                (false, true) => prefix.to_owned(),
                (false, false) => format!("{prefix}::{head}"),
            };
            for item in split_top_level(&tree[open + 1..close]) {
                expand(&next_prefix, item, out);
            }
            return;
        }
        // Strip `as Alias` before collapsing whitespace around `::`
        let path = tree.split(" as ").next().unwrap_or(tree);
        let path: String = path.chars().filter(|c| !c.is_whitespace()).collect();
        let path = path.trim_start_matches("::");
        if path.is_empty() {
            return;
        }
        let full = if path == "self" {
            prefix.to_owned()
        } else if prefix.is_empty() {
            path.to_owned()
        } else {
            format!("{prefix}::{path}")
        };
        if !full.is_empty() {
            out.push(full);
        }
    }

    let use_re = regex::Regex::new(r"\buse\s+([^;]+);").expect("valid regex");
    let mut paths = Vec::new();
    for cap in use_re.captures_iter(code) {
        expand("", &cap[1], &mut paths);
    }
    paths
}

/// Strips ONLY `#[cfg(test)]`-annotated items/blocks from already comment- and string-stripped Rust
/// source, replacing their bytes with spaces while preserving every newline so byte offsets map
/// 1-to-1 to original line numbers.
///
/// Running `strip_comments_and_strings` FIRST guarantees `// #[cfg(test)]` in comments or
/// `"#[cfg(test)]"` in string literals can never mask production code, and skipping balanced
/// item blocks guarantees a mid-file `#[cfg(test)] fn helper()` never hides production code below it.
pub(crate) fn strip_cfg_test_items(code: &str) -> String {
    let cfg_start_re = regex::Regex::new(r"#\s*\[\s*cfg\s*\(").expect("valid regex");
    let test_tok_re = regex::Regex::new(r"\btest\b").expect("valid regex");
    let bytes = code.as_bytes();
    let len = bytes.len();
    let mut mask = vec![false; len];

    let mut pos = 0usize;
    while pos < len {
        let Some(m) = cfg_start_re.find(&code[pos..]) else {
            break;
        };
        let start = pos + m.start();
        let inner_start = pos + m.end();
        // Scan balanced `(...)` for `cfg(...)` so nested `#[cfg(all(test, any(loom, shuttle)))]` matches cleanly.
        let mut i = inner_start;
        let mut cdepth = 1usize;
        while i < len && cdepth > 0 {
            match bytes[i] {
                b'(' => cdepth += 1,
                b')' => cdepth -= 1,
                _ => {}
            }
            i += 1;
        }
        if cdepth != 0 {
            break;
        }
        let inner = code[inner_start..i - 1].trim();
        // Skip whitespace and closing `]` of `#[cfg(...)]`.
        while i < len && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= len || bytes[i] != b']' {
            pos = inner_start;
            continue;
        }
        i += 1;

        // Only match `cfg(test)` or `cfg(all(..., test, ...))` where `test` is a direct argument (not `not(test)`).
        let is_cfg_test = if inner == "test" {
            true
        } else if let Some(rest) = inner.strip_prefix("all") {
            let rest = rest.trim_start();
            if let Some(body) = rest.strip_prefix('(').and_then(|s| s.strip_suffix(')')) {
                // Check top-level comma-separated arguments of `all(...)` for bare `test`.
                let mut depth = 0usize;
                let mut arg_start = 0usize;
                let mut found_test = false;
                for (bidx, ch) in body.char_indices() {
                    match ch {
                        '(' => depth += 1,
                        ')' => depth = depth.saturating_sub(1),
                        ',' if depth == 0 => {
                            if body[arg_start..bidx].trim() == "test" {
                                found_test = true;
                            }
                            arg_start = bidx + 1;
                        }
                        _ => {}
                    }
                }
                if body[arg_start..].trim() == "test" {
                    found_test = true;
                }
                found_test && test_tok_re.is_match(body)
            } else {
                false
            }
        } else {
            false
        };
        if !is_cfg_test {
            pos = i;
            continue;
        }
        // Skip whitespace and any chained `#[...]` attributes attached to the same item.
        loop {
            while i < len && bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            if i + 1 < len && bytes[i] == b'#' && bytes[i + 1] == b'[' {
                i += 2;
                let mut bdepth = 1usize;
                while i < len && bdepth > 0 {
                    match bytes[i] {
                        b'[' => bdepth += 1,
                        b']' => bdepth -= 1,
                        _ => {}
                    }
                    i += 1;
                }
            } else {
                break;
            }
        }
        // Advance to either item-terminating `;` or item-opening `{ ... }` (ignoring `;` inside parens/brackets).
        let mut pdepth = 0usize;
        while i < len {
            match bytes[i] {
                b'(' | b'[' => {
                    pdepth += 1;
                    i += 1;
                }
                b')' | b']' => {
                    pdepth = pdepth.saturating_sub(1);
                    i += 1;
                }
                b';' if pdepth == 0 => {
                    i += 1;
                    break;
                }
                b'{' if pdepth == 0 => {
                    i += 1;
                    let mut depth = 1usize;
                    while i < len && depth > 0 {
                        match bytes[i] {
                            b'{' => depth += 1,
                            b'}' => depth -= 1,
                            _ => {}
                        }
                        i += 1;
                    }
                    break;
                }
                _ => i += 1,
            }
        }
        for slot in &mut mask[start..i.min(len)] {
            *slot = true;
        }
        pos = i;
    }

    let mut out = String::with_capacity(len);
    for (idx, ch) in code.char_indices() {
        if mask[idx] && ch != '\n' {
            out.push(' ');
        } else {
            out.push(ch);
        }
    }
    out
}
