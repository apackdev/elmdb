"""Mutate what a change touches, each crate against its own suite, and fail on a survivor.

`python3 scripts/mutants-in-diff.py BASE [JOBS] [--shard K/N] [--windows-only] [--resume] [--file GLOB ...] [--re PATTERN ...] [--test-filter EXPR] [--plan] [--max-mutants N] [--seed STR] [--history PATH] [--recent PATH] [--expect-plan DIGEST] [--per-shard N] [--max-shards N] [--copy-target] [--single-stage] [--mutants-file PATH]`:
cargo-mutants over `git diff BASE...HEAD`, what HEAD changed since it left BASE, once per workspace crate, testing each
crate against its own suite (plus downstream integration/DST test packages for internal v2 layered crates). Exits
nonzero when a mutant is missed, or when cargo-mutants itself fails (a bad diff, a baseline that doesn't pass): a
survivor is a test missing, or an equivalent mutant a `// mutant-skip:` names with why. A timeout is reported separately. Required replays fail without a recorded catch. In GitHub Actions each is annotated on its line and written
to the step summary.

The configuration every run here reads is the one `cargo xtask mutant-exclusions` writes: `.cargo/mutants.toml` with an
exclusion for each `// mutant-skip:` comment, which only the source holds.

It also exits nonzero when a mutant failed to build for want of a file or a manifest that reads, and not for what
the mutant changed: cargo-mutants lists such a mutant as unviable, as it does one whose replacement doesn't compile, but
it means the copy of the tree the mutant was built in was damaged, and the mutant was never tested.

`--resume` leaves out the mutants an earlier run of the same change caught, so a run that was stopped, or one of
several shares run again, tests only what is left. What was caught is kept in `target/mutants-in-diff/<crate>/caught.txt`
beside the diff it was caught in, and forgotten when the diff is another.

`--file`, `--re` and `--test-filter` narrow a local iteration without bypassing the 20 GB disk floor or exclusions:
`--file` limits mutation to matching Rust paths or globs in the diff (refusing filters that match no changed file),
`--re` filters mutant names (not combined with `--windows-only`), and `--test-filter` hands a cargo-nextest `-E`
expression to cargo-mutants in place of the default suite filter (requiring a single crate in scope). Outside CI, when
no `cargo-mutants` process is running, unlocked `cargo-mutants-*` temp copies idle past an hour are swept before the
disk check.

`--shard K/N` tests the Kth of N shares of the mutants, so N runners split them; each runs the unmutated baseline,
which is what its timeouts are measured from. `--windows-only` mutates only the code that compiles on Windows alone,
which a Linux run can't build: the rest of the change is Linux's to mutate.

A mutant of code the runner doesn't compile, behind a `#[cfg(...)]` for another platform, builds unchanged and passes
every test, so it would be reported missed whatever the tests: a Linux run leaves out code compiled only on another
platform, and a Windows run takes only code compiled on Windows alone. macOS-only code is read on a Mac
(`docs/architecture/testing.md`, Mutation testing).
"""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import subprocess
import sys
import tempfile
import time
import tomllib

try:
    import fcntl
except ImportError:
    fcntl = None

# Exit codes cargo-mutants answers for a run that tested what it was given: nothing missed, a mutant missed, a timeout
TESTED = {0, 2, 3}
# Optional per-crate extra nextest arguments when no explicit --test-filter is provided
SUITE_ARGS = {}
# Internal v2 layered crates whose mutants are tested against BOTH their own crate suite AND downstream DST/E2E suites
LAYERED_TEST_PACKAGES = {
    "elmdb-storage": ("elmdb-sim", "elmdb-hardwood", "elmdb"),
    "elmdb-os": ("elmdb",),
    "elmdb-hardwood": ("elmdb",),
    "elmdb-wire": ("elmdb",),
    "elmdb-engine": ("elmdb",),
    "elmdb-projections": ("elmdb-vec", "elmdb-query", "elmdb"),
    "elmdb-vec": ("elmdb",),
    "elmdb-query": ("elmdb",),
    "elmdb-invalidation": ("elmdb",),
}
# Each job's copy builds the workspace from cold in the system's temporary directory: below the floor `cargo xtask
# pre-push` holds a run to (`xtask/src/build_dir.rs`, FLOOR) the disk would fill part way through, and the copies with
# it, and whatever else the machine runs. Nothing is run when nothing is in scope, so nothing is asked of the disk then.
# A CI runner's disk is its run's alone, which a full disk ends and nothing more, and holds less than the floor
FLOOR = 20 << 30
# A cargo-mutants copy written to within an hour may still belong to a running job and is never swept
IN_USE_SECS = 60 * 60
# What a build's log says when a file of the tree it was built in is missing or doesn't read
DAMAGED = re.compile(r"could not parse .* \(manifest\)|failed to (read|load) |No such file or directory")

# What each runner's platform answers for the cfg predicates that name one; anything else (test, a feature) is
# unknown, and code behind an unknown predicate is never taken for another platform's. Plain mutation builds never
# pass `--cfg loom` or `--cfg shuttle`, so those cfgs are False on both platforms (cancelling out in --windows-only).
PLATFORMS = {
    "linux": {
        "unix": True,
        "windows": False,
        "target_os": "linux",
        "target_family": "unix",
        "target_pointer_width": "64",
        "loom": False,
        "shuttle": False,
    },
    "macos": {
        "unix": True,
        "windows": False,
        "target_os": "macos",
        "target_family": "unix",
        "target_pointer_width": "64",
        "loom": False,
        "shuttle": False,
    },
    "windows": {
        "unix": False,
        "windows": True,
        "target_os": "windows",
        "target_family": "windows",
        "target_pointer_width": "64",
        "loom": False,
        "shuttle": False,
    },
    "shuttle-linux": {
        "unix": True,
        "windows": False,
        "target_os": "linux",
        "target_family": "unix",
        "target_pointer_width": "64",
        "loom": False,
        "shuttle": True,
    },
}


def holds(predicate, platform):
    """Whether a cfg predicate holds on `platform`: True, False, or None when it names something else"""
    tokens = re.findall(r'"(?:\\.|[^"\\])*"|[A-Za-z_][A-Za-z0-9_]*|[(),=]', predicate)
    if not tokens:
        return None
    at = 0

    def parse():
        nonlocal at
        if at >= len(tokens):
            return None
        name = tokens[at]
        at += 1
        if at < len(tokens) and tokens[at] == "(":
            at += 1
            values = []
            while at < len(tokens) and tokens[at] != ")":
                values.append(parse())
                if at < len(tokens) and tokens[at] == ",":
                    at += 1
            if at < len(tokens) and tokens[at] == ")":
                at += 1
            if name == "all":
                return False if False in values else (True if all(v is True for v in values) else None)
            if name == "any":
                return True if True in values else (False if all(v is False for v in values) else None)
            if name == "not":
                return None if not values or values[0] is None else not values[0]
            return None
        if at < len(tokens) and tokens[at] == "=":
            if at + 1 >= len(tokens):
                return None
            value = tokens[at + 1].strip('"')
            at += 2
            known = PLATFORMS[platform].get(name)
            return None if known is None else known == value
        known = PLATFORMS[platform].get(name)
        return known if isinstance(known, bool) else None

    return parse()


def _raw_string_start(line, pos):
    """If a Rust raw string (`r#"`, `br#"`, `cr#"`) starts at `pos`, return `(hash_count, after_quote)`."""
    if line[pos] != "r":
        return None
    if pos > 0:
        prev = line[pos - 1]
        if prev in "bc" and (pos == 1 or not (line[pos - 2].isalnum() or line[pos - 2] == "_")):
            pass
        elif prev.isalnum() or prev == "_":
            return None
    idx = pos + 1
    while idx < len(line) and line[idx] == "#":
        idx += 1
    if idx < len(line) and line[idx] == '"':
        return idx - (pos + 1), idx + 1
    return None


def _skip_char_literal(text, pos):
    """If `text[pos]` begins a Rust char literal (e.g. `'a'`, `'\\''`, `'\\"'`, `'\\u{1F600}'`, `b'}'`),
    return the index just past the closing `'`; otherwise return `None` (so lifetimes like `'a` are left intact)."""
    n = len(text)
    if pos >= n or text[pos] != "'":
        return None
    i = pos + 1
    if i >= n:
        return None
    if text[i] == "\\":
        i += 1
        if i >= n:
            return None
        esc = text[i]
        if esc == "u" and i + 1 < n and text[i + 1] == "{":
            close = text.find("}", i + 2)
            if close != -1 and close + 1 < n and text[close + 1] == "'":
                return close + 2
            return None
        if esc == "x" and i + 3 < n and text[i + 3] == "'":
            return i + 4
        if i + 1 < n and text[i + 1] == "'":
            return i + 2
        return None
    if text[i] != "'" and text[i] != "\n" and i + 1 < n and text[i + 1] == "'":
        return i + 2
    return None


def _strip_literals_and_comments(text):
    """Replace comments (`//`, nested `/* ... */`), strings (normal, raw, byte, c), and char literals in `text`
    with spaces (keeping quotes on empty `""` / `''` placeholders and preserving every `\\n`), returning a string
    of identical length and line structure."""
    out = []
    n = len(text)
    i = 0
    block_comment = 0
    raw_hashes = None
    in_string = False
    escaped = False
    while i < n:
        ch = text[i]
        if block_comment > 0:
            if ch == "/" and i + 1 < n and text[i + 1] == "*":
                block_comment += 1
                out.append("  ")
                i += 2
            elif ch == "*" and i + 1 < n and text[i + 1] == "/":
                block_comment -= 1
                out.append("  ")
                i += 2
            else:
                out.append("\n" if ch == "\n" else " ")
                i += 1
            continue
        if raw_hashes is not None:
            if ch == '"' and text.startswith("#" * raw_hashes, i + 1):
                out.append('"' + " " * raw_hashes)
                i += 1 + raw_hashes
                raw_hashes = None
            else:
                out.append("\n" if ch == "\n" else " ")
                i += 1
            continue
        if in_string:
            if escaped:
                out.append("\n" if ch == "\n" else " ")
                escaped = False
            elif ch == "\\":
                out.append(" ")
                escaped = True
            elif ch == '"':
                out.append('"')
                in_string = False
            else:
                out.append("\n" if ch == "\n" else " ")
            i += 1
            continue
        if ch == "/" and i + 1 < n and text[i + 1] == "/":
            while i < n and text[i] != "\n":
                out.append(" ")
                i += 1
            continue
        if ch == "/" and i + 1 < n and text[i + 1] == "*":
            block_comment = 1
            out.append("  ")
            i += 2
            continue
        raw = _raw_string_start(text, i)
        if raw is not None:
            raw_hashes, end = raw
            out.append(" " * (end - i - 1) + '"')
            i = end
            continue
        if ch == "'":
            end_char = _skip_char_literal(text, i)
            if end_char is not None:
                out.append("'" + " " * (end_char - i - 2) + "'")
                i = end_char
                continue
        if ch == '"':
            in_string = True
            out.append('"')
            i += 1
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def _find_cfg_attrs(lines, clean_lines):
    """Yield `(is_inner, predicate, start_line, end_line, after_text, brace_depth)` for each `#![cfg(...)]` and `#[cfg(...)]`."""
    n = len(lines)
    start_re = re.compile(r"#(!?)\[\s*cfg\s*\(")
    brace_depth = 0
    line_idx = 0
    while line_idx < n:
        cline = clean_lines[line_idx]
        pos = 0
        line_len = len(cline)
        while pos < line_len:
            ch = cline[pos]
            if ch == "{":
                brace_depth += 1
                pos += 1
                continue
            if ch == "}":
                brace_depth = max(0, brace_depth - 1)
                pos += 1
                continue
            if ch == "#":
                match = start_re.match(cline, pos)
                if match:
                    is_inner = match.group(1) == "!"
                    depth = 1
                    pred_parts = []
                    cur_line = line_idx
                    idx = match.end()
                    found_end = None
                    while cur_line < n:
                        cur_clean = clean_lines[cur_line]
                        cur_raw = lines[cur_line]
                        chunk_start = idx
                        while idx < len(cur_clean):
                            c = cur_clean[idx]
                            if c == "(":
                                depth += 1
                            elif c == ")":
                                depth -= 1
                                if depth == 0:
                                    pred_parts.append(cur_raw[chunk_start:idx])
                                    tail = cur_clean[idx + 1:]
                                    close_match = re.match(r"\s*\]", tail)
                                    if close_match:
                                        after_idx = idx + 1 + close_match.end()
                                        found_end = (cur_line, after_idx, cur_clean[after_idx:])
                                    else:
                                        found_end = (cur_line, idx + 1, "")
                                    break
                            idx += 1
                        if found_end is not None:
                            break
                        pred_parts.append(cur_raw[chunk_start:])
                        cur_line += 1
                        idx = 0
                    if found_end is None:
                        return
                    end_line, after_idx, after_text = found_end
                    predicate = " ".join(pred_parts)
                    yield is_inner, predicate, line_idx, end_line, after_text, brace_depth
                    if end_line > line_idx:
                        line_idx = end_line
                        cline = clean_lines[line_idx]
                        line_len = len(cline)
                    pos = after_idx
                    continue
            pos += 1
        line_idx += 1


def _strip_leading_attrs(code, attr_depth):
    """Strip any leading `#[...]` attributes (including multiline ones) from `code`, returning `(rest, attr_depth)`."""
    i = 0
    n = len(code)
    while True:
        if attr_depth > 0:
            while i < n and attr_depth > 0:
                if code[i] == "[":
                    attr_depth += 1
                elif code[i] == "]":
                    attr_depth -= 1
                i += 1
            if attr_depth > 0:
                return "", attr_depth
        while i < n and code[i].isspace():
            i += 1
        if i + 1 < n and code[i] == "#" and code[i + 1] == "[":
            attr_depth = 1
            i += 2
            continue
        return code[i:], attr_depth


def compiled_out_text(text, platform):
    """The 1-based line numbers of Rust source `text` behind a `#[cfg(...)]` that doesn't hold on `platform`."""
    lines = text.splitlines()
    clean_lines = _strip_literals_and_comments(text).splitlines()
    out = set()
    attrs = list(_find_cfg_attrs(lines, clean_lines))
    for is_inner, predicate, start_line, end_line, after_text, attr_brace_depth in attrs:
        if holds(predicate, platform) is not False:
            continue
        if is_inner:
            if attr_brace_depth == 0:
                return set(range(1, len(lines) + 1))
            # Nested `#![cfg(...)]` inside an inline `mod { ... }` excludes only the enclosing block,
            # not sibling items outside that module.
            open_line = start_line
            back_depth = 0
            for idx in range(start_line, -1, -1):
                for ch in reversed(clean_lines[idx]):
                    if ch == "}":
                        back_depth += 1
                    elif ch == "{":
                        if back_depth == 0:
                            open_line = idx
                            break
                        back_depth -= 1
                else:
                    continue
                break
            fwd_depth = 0
            close_line = len(clean_lines) - 1
            rest_inner = [after_text] + clean_lines[end_line + 1:]
            for offset, code in enumerate(rest_inner):
                done = False
                for ch in code:
                    if ch == "{":
                        fwd_depth += 1
                    elif ch == "}":
                        if fwd_depth == 0:
                            close_line = end_line + offset
                            done = True
                            break
                        fwd_depth -= 1
                if done:
                    break
            out.update(range(open_line + 1, close_line + 2))
            continue
        # The item the attribute is on: to its closing brace, to the `;` or `,` that ends a statement or a field first,
        # or to the brace closing what holds it
        depth, parens, angles, opened, end = 0, 0, 0, False, None
        attr_depth = 0
        needs_semi = False
        saw_head = False
        rest = [after_text] + clean_lines[end_line + 1:]

        def _peek_else(cur_offset, next_idx):
            tail = rest[cur_offset][next_idx:]
            if tail.strip():
                return bool(re.match(r"^\s*else\b", tail))
            for nxt_line in rest[cur_offset + 1:]:
                if nxt_line.strip():
                    return bool(re.match(r"^\s*else\b", nxt_line))
            return False

        for offset, code in enumerate(rest):
            if not opened and depth == 0 and parens == 0 and angles == 0:
                code, attr_depth = _strip_leading_attrs(code, attr_depth)
                if not code:
                    continue
                if not saw_head:
                    saw_head = True
                    needs_semi = bool(
                        re.match(r"^\s*(?:(?:pub(?:\s*\([^)]*\))?\s+)?(?:const\s+(?!fn\b)|static\b)|let\b|return\b)", code)
                    )
            code_len = len(code)
            j = 0
            while j < code_len:
                char = code[j]
                if char in "([":
                    parens += 1
                elif char in ")]":
                    parens = max(0, parens - 1)
                elif char == "<" and depth == 0 and not opened:
                    nxt = code[j + 1] if j + 1 < code_len else ""
                    if nxt in "<=":
                        j += 2
                        continue
                    angles += 1
                elif char == ">" and depth == 0 and not opened:
                    prev = code[j - 1] if j > 0 else ""
                    nxt = code[j + 1] if j + 1 < code_len else ""
                    if prev in "-=" or nxt == "=":
                        j += 1
                        continue
                    angles = max(0, angles - 1)
                elif char == "{":
                    depth, opened, angles = depth + 1, True, 0
                elif char == "}":
                    depth -= 1
                elif char == ";" and depth == 0 and parens == 0 and (not opened or needs_semi):
                    end = offset
                    break
                elif char == "," and depth == 0 and parens == 0 and angles == 0 and not opened:
                    end = offset
                    break
                if depth < 0:
                    end = offset
                    break
                if opened and depth == 0:
                    if needs_semi:
                        pass
                    elif _peek_else(offset, j + 1):
                        opened = False
                    else:
                        end = offset
                        break
                j += 1
            if end is not None:
                break
        last_line = end_line + (end if end is not None else len(rest) - 1)
        # When `#[cfg(...)]` stands alone on its line, start excluding at `end_line + 2` (the first line of
        # the annotated item) so a compiled function whose first statement begins with a compiled-out
        # `#[cfg(...)]` does not have its whole-function-body mutant (anchored on the attribute line) dropped.
        first_line = (start_line + 1) if after_text.strip() else (end_line + 2)
        if first_line <= last_line + 1:
            out.update(range(first_line, last_line + 2))
    return out


def compiled_out(root, path, platform):
    """The lines of a source file behind a `#[cfg(...)]` that doesn't hold on `platform`"""
    return compiled_out_text((root / path).read_text(encoding="utf-8"), platform)


def lines_pattern(path, numbers):
    """A regex over cargo-mutants' names for the mutants on these lines of `path`"""
    return f"^{re.escape(path)}:({'|'.join(str(n) for n in sorted(numbers))}):"


def _profile_dirs(target):
    """Profile directories under a Cargo `target` directory that carry a `.cargo-lock` (up to depth 2)."""
    found = []
    if not target.is_dir() or target.is_symlink():
        return found

    def visit(directory, depth):
        lock = directory / ".cargo-lock"
        if not lock.is_symlink() and lock.is_file():
            found.append(directory)
        if depth == 0:
            return
        try:
            children = list(directory.iterdir())
        except OSError:
            return
        for child in children:
            if child.is_dir() and not child.is_symlink():
                visit(child, depth - 1)

    visit(target, 2)
    return found


def _newest_in_dir(directory, newest):
    """Newest mtime of `directory` and its direct children (shallow, without following symlinks)."""
    try:
        newest = max(newest, directory.lstat().st_mtime)
        children = list(directory.iterdir())
    except OSError:
        return newest
    for child in children:
        try:
            newest = max(newest, child.lstat().st_mtime)
        except OSError:
            pass
    return newest


def _copy_activity_mtime(copy_dir):
    """Newest modification time across `copy_dir`, its `target/` layout, and per-crate incremental/fingerprint dirs."""
    newest = copy_dir.lstat().st_mtime
    target = copy_dir / "target"
    if target.is_dir() and not target.is_symlink():
        newest = _newest_in_dir(target, newest)
        for profile in _profile_dirs(target):
            try:
                newest = max(newest, profile.lstat().st_mtime)
            except OSError:
                pass
            for sub in ("deps", "build"):
                try:
                    newest = max(newest, (profile / sub).lstat().st_mtime)
                except OSError:
                    pass
            # Rebuilding an existing crate mutates entries inside `<crate>-<hash>/` without updating its parent dir's mtime
            for sub in (".fingerprint", "incremental"):
                newest = _newest_in_dir(profile / sub, newest)
    return newest


def _rmtree_force(entry):
    """Remove `entry`, relaxing read-only permissions inside it if a permission error blocks deletion."""
    try:
        shutil.rmtree(entry)
        return
    except PermissionError:
        pass
    stack = [entry]
    while stack:
        current = stack.pop()
        try:
            if not current.is_symlink():
                os.chmod(current, current.lstat().st_mode | 0o700)
        except OSError:
            pass
        try:
            children = list(current.iterdir())
        except OSError:
            continue
        for child in children:
            if child.is_symlink():
                continue
            try:
                os.chmod(child, child.lstat().st_mode | 0o700)
            except OSError:
                pass
            if child.is_dir():
                stack.append(child)
    shutil.rmtree(entry)


def _ps_has_cargo_mutants(ps_output, self_pid=None):
    """Whether `ps -A -o pid=,comm=` output lists a running `cargo-mutants` process."""
    for line in ps_output.splitlines():
        parts = line.strip().split(None, 1)
        if len(parts) != 2:
            continue
        pid_text, comm = parts
        if self_pid is not None and pid_text.isdigit() and int(pid_text) == self_pid:
            continue
        if PurePosixPath(comm.strip()).name == "cargo-mutants":
            return True
    return False


def cargo_mutants_running():
    """Whether any `cargo-mutants` process is running on this host (fails closed as True if `ps` fails)."""
    try:
        probe = subprocess.run(
            ["ps", "-A", "-o", "pid=,comm="],
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError:
        return True
    if probe.returncode != 0:
        return True
    return _ps_has_cargo_mutants(probe.stdout, self_pid=os.getpid())


def sweep_orphaned_copies(tmp_root, now=None, min_age_secs=IN_USE_SECS, is_running=cargo_mutants_running):
    """Remove orphaned `cargo-mutants-*` temp copies idle past `min_age_secs` whose `.cargo-lock`s are unheld.

    Skips sweeping entirely while any `cargo-mutants` process is running (Cargo releases `.cargo-lock` once tests
    start, and a machine sleep can push a live run past `min_age_secs`). Holds every nested `.cargo-lock` exclusively
    across removal on Unix as defense-in-depth. Returns the paths removed.
    """
    if fcntl is None or is_running():
        return []
    now = time.time() if now is None else now
    removed = []
    open_flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        entries = list(Path(tmp_root).iterdir())
    except OSError:
        return removed
    for entry in entries:
        if not entry.name.startswith("cargo-mutants-"):
            continue
        if entry.is_symlink() or not entry.is_dir():
            continue
        try:
            activity = _copy_activity_mtime(entry)
        except OSError:
            continue
        if now - activity <= min_age_secs:
            continue
        locks = [profile / ".cargo-lock" for profile in _profile_dirs(entry / "target")]
        fds = []
        busy = False
        try:
            for lock in locks:
                try:
                    # BSD flock accepts O_RDONLY on both Linux and macOS without creating or modifying the lock file
                    fd = os.open(lock, open_flags)
                except FileNotFoundError:
                    continue
                except OSError:
                    busy = True
                    break
                fds.append(fd)
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError:
                    busy = True
                    break
            if busy:
                continue
            _rmtree_force(entry)
            removed.append(entry)
        except OSError as error:
            print(f"Warning: could not sweep orphaned {entry}: {error}", file=sys.stderr)
            continue
        finally:
            for fd in fds:
                try:
                    os.close(fd)
                except OSError:
                    pass
    return removed


def _glob_matches(path, pattern):
    """Match a POSIX relative `path` against a globset-style `pattern` (`*` stays within one segment, `**/` crosses any)."""
    parts = ["^"]
    at = 0
    length = len(pattern)
    while at < length:
        if pattern.startswith("**/", at):
            parts.append("(?:[^/]+/)*")
            at += 3
        elif pattern.startswith("**", at):
            parts.append(".*")
            at += 2
        elif pattern[at] == "*":
            parts.append("[^/]*")
            at += 1
        elif pattern[at] == "?":
            parts.append("[^/]")
            at += 1
        elif pattern[at] == "[":
            end = at + 1
            if end < length and pattern[end] in "!^":
                end += 1
            if end < length and pattern[end] == "]":
                end += 1
            end = pattern.find("]", end)
            if end == -1:
                parts.append(re.escape(pattern[at]))
                at += 1
            else:
                body = pattern[at + 1:end]
                if body.startswith("!"):
                    body = "^" + body[1:]
                parts.append(f"[{body}]")
                at = end + 1
        else:
            parts.append(re.escape(pattern[at]))
            at += 1
    parts.append("$")
    return re.match("".join(parts), path) is not None


def _owner_crate(file_path, crates_by_specificity):
    """Return the owning crate name for repo-relative `file_path`, matching the longest crate path first."""
    for name, path, _ in crates_by_specificity:
        if file_path.startswith(f"{path}/"):
            return name
    return None


def select_crate_files(crates, changed_rust, scope, file_filters, root=None):
    """Map each workspace crate name to the `--file` arguments to hand to cargo-mutants.

    Without `file_filters`, selects every crate that has changed `.rs` files in `changed_rust` (or in `scope` under
    `--windows-only`). With `file_filters`, matches each path or glob (including cross-crate globs) against
    `changed_rust`, refusing any filter that matches no changed workspace Rust file, and routes matched files to their
    owning crate (intersected with `scope` under `--windows-only`).
    """
    by_crate = {name: [] for name, _, _ in crates}
    # Match longest crate path first so nested crates win over an enclosing one
    crates_by_specificity = sorted(crates, key=lambda item: len(item[1]), reverse=True)
    crate_paths = {path for _, path, _ in crates}

    if not file_filters:
        if scope is not None:
            for file in scope:
                owner = _owner_crate(file, crates_by_specificity)
                if owner is not None and file not in by_crate[owner]:
                    by_crate[owner].append(file)
            return by_crate
        touched_crates = {
            owner
            for file in changed_rust
            if (owner := _owner_crate(file, crates_by_specificity)) is not None
        }
        return {name: ([f"{path}/**"] if name in touched_crates else []) for name, path, _ in crates}

    workspace_rust = [
        (file, owner)
        for file in changed_rust
        if (owner := _owner_crate(file, crates_by_specificity)) is not None
    ]
    scope_set = None if scope is None else set(scope)
    for raw in file_filters:
        raw_posix = raw.replace("\\", "/")
        had_trailing_slash = raw_posix.endswith("/")
        pure = PurePosixPath(raw_posix)
        pattern = pure.as_posix()
        if not pattern or pattern == "." or pure.is_absolute() or ".." in pure.parts:
            raise ValueError(f"--file {raw!r} must be a repo-relative path or glob inside the workspace")
        is_glob = any(ch in pattern for ch in "*?[")
        if pattern in crate_paths or had_trailing_slash or (not is_glob and root is not None and (Path(root) / pattern).is_dir()):
            pattern = f"{pattern}/**"
        matched = [(file, owner) for file, owner in workspace_rust if _glob_matches(file, pattern)]
        if not matched:
            raise ValueError(f"--file {raw!r} matches no workspace Rust file changed in the diff")
        for file, owner in matched:
            if scope_set is not None and file not in scope_set:
                continue
            if file not in by_crate[owner]:
                by_crate[owner].append(file)
    return by_crate


def validate_test_filter_scope(crate_files, test_filter):
    """Refuse `--test-filter` when multiple crates are in scope, since one nextest expression cannot fit every crate."""
    if test_filter is None:
        return
    active_crates = [name for name, files in crate_files.items() if files]
    if len(active_crates) > 1:
        joined = ", ".join(active_crates)
        raise ValueError(
            f"--test-filter applies to a single crate, but this selection spans multiple crates ({joined}): "
            "pass --file to narrow to one crate"
        )


def parse_shard_spec(shard_spec):
    """Parse `K/N` shard syntax (0-indexed `0 <= K < N`) into `(k, n)`."""
    parts = shard_spec.split("/")
    if len(parts) != 2 or not parts[0].isdigit() or not parts[1].isdigit():
        raise ValueError(f"--shard {shard_spec!r} must have the form K/N with 0 <= K < N")
    k, n = int(parts[0]), int(parts[1])
    if n <= 0 or k < 0 or k >= n:
        raise ValueError(f"--shard {shard_spec!r} must have 0 <= K < N and N > 0")
    return k, n


def stratified_sample(per_crate, max_mutants, seed="default"):
    """Deterministically sample up to `max_mutants` across crates in `per_crate`.

    When `total <= max_mutants` or `max_mutants <= 0`, returns a shallow copy of all mutants
    (exhaustive). Otherwise allocates proportional per-crate quotas (guaranteeing at least 1 mutant
    from every non-empty crate whenever `max_mutants >= len(non_empty)`) and samples deterministically
    using `seed`.
    """
    ordered_crates = sorted(per_crate)
    non_empty = [c for c in ordered_crates if per_crate[c]]
    total = sum(len(per_crate[c]) for c in non_empty)
    if max_mutants <= 0 or total <= max_mutants:
        return {c: list(per_crate[c]) for c in ordered_crates}

    quotas = {c: 0 for c in non_empty}
    if max_mutants < len(non_empty):
        # Fewer slots than touched crates: pick `max_mutants` crates deterministically by hash(seed, crate).
        ranked = sorted(
            non_empty,
            key=lambda c: hashlib.sha256(f"{seed}:{c}".encode("utf-8")).hexdigest(),
        )
        for c in ranked[:max_mutants]:
            quotas[c] = 1
    else:
        # Proportional floor with minimum 1 per non-empty crate, then distribute remainder by largest fraction.
        remainders = []
        allocated = 0
        for c in non_empty:
            exact = max_mutants * len(per_crate[c]) / total
            base = max(1, min(len(per_crate[c]), int(math.floor(exact))))
            quotas[c] = base
            allocated += base
            remainders.append((exact - base, len(per_crate[c]), c))
        # If the minimum-1 floor pushed `allocated` above `max_mutants`, trim from the largest quotas (> 1).
        while allocated > max_mutants:
            trimmable = sorted((quotas[c], c) for c in non_empty if quotas[c] > 1)
            if not trimmable:
                break
            _, c = trimmable[-1]
            quotas[c] -= 1
            allocated -= 1
        # Distribute remaining slots to crates with highest fractional remainder and remaining capacity.
        remainders.sort(key=lambda item: (-item[0], -item[1], item[2]))
        while allocated < max_mutants:
            progressed = False
            for _, _, c in remainders:
                if allocated >= max_mutants:
                    break
                if quotas[c] < len(per_crate[c]):
                    quotas[c] += 1
                    allocated += 1
                    progressed = True
            if not progressed:
                break

    sampled = {}
    for c in ordered_crates:
        items = list(per_crate[c])
        q = quotas.get(c, 0)
        if q <= 0:
            sampled[c] = []
        elif q >= len(items):
            sampled[c] = items
        else:
            indices = sorted(ranked_indices(items, f"{seed}:{c}")[:q])
            sampled[c] = [items[i] for i in indices]
    return sampled


# Per runner and crate, in seconds (baseline, marginal time including second stages).
# Linux runs 50501939013 and 50593420349 on #299. See docs/architecture/testing.md.
COSTS = {
    "elmdb": (57, 40), "elmdb-cli": (27, 1), "elmdb-engine": (19, 21),
    "elmdb-hardwood": (47, 69), "elmdb-invalidation": (31, 14), "elmdb-node": (28, 2),
    "elmdb-os": (5, 1), "elmdb-projections": (26, 44), "elmdb-query": (37, 50),
    "elmdb-sim": (9, 2), "elmdb-storage": (7, 1), "elmdb-vec": (23, 17), "elmdb-wire": (8, 26),
}


def identity(mutant):
    """Keep the path and mutation, independent of line movement and platform separators."""
    match = re.fullmatch(r"([^:]+):\d+:\d+: (.+)", mutant)
    if not match:
        return mutant
    return match[1].replace("\\", "/") + ": " + match[2]


def ranked_indices(items, seed):
    # Occurrence numbers distinguish identical operators within a function without hashing source positions.
    occurrences = {}
    ranks = []
    for i, item in enumerate(items):
        key = identity(item)
        ordinal = occurrences.get(key, 0)
        occurrences[key] = ordinal + 1
        ranks.append((hashlib.sha256(f"{seed}\0{key}\0{ordinal}".encode()).digest(), i))
    return [i for _, i in sorted(ranks)]


def balance(selected, count, expensive=()):
    """Minimize the slowest predicted shard among contiguous cuts of a crate-ordered list.

    With a fixed time limit, taking the longest fitting prefix always leaves the cheapest suffix.
    Each cut can duplicate just one crate's setup. Force a cut when each remaining shard needs one item.
    """
    if not count:
        return [], []
    work = []
    for crate in sorted(selected):
        setup, unit = COSTS.get(crate, (30, 30))
        for name in selected[crate]:
            # The two confirmed survivors spent 191s and 219s in Stage 2 alone.
            work.append((crate, name, setup, max(unit, 205) if name in expensive else unit))
    shards = [{c: [] for c in selected} for _ in range(count)]
    loads = [0] * count
    if not work:
        return shards, loads

    def split(limit, write=False):
        shard = load = 0
        previous = None
        for i, (crate, name, setup, unit) in enumerate(work):
            cost = unit + (setup if previous != crate else 0)
            if load and (load + cost > limit or len(work) - i <= count - shard - 1):
                shard += 1
                if shard >= count:
                    return False
                load = 0
                cost = setup + unit
            load += cost
            previous = crate
            if write:
                shards[shard][crate].append(name)
                loads[shard] = load
        return True

    low = max(setup + unit for _, _, setup, unit in work)
    high = sum(setup + unit for _, _, setup, unit in work)
    while low < high:
        mid = (low + high) // 2
        if split(mid):
            high = mid
        else:
            low = mid + 1
    split(low, write=True)
    return shards, loads


def site_key(name):
    """Sort sightings by file and numeric position, even if discovery order differs."""
    path, line, column, action = name.split(":", 3) if name.count(":") >= 3 else (name, 0, 0, "")
    return path.replace("\\", "/"), int(line), int(column), action


def load_pins(replacements=None):
    """An optional context directly above a pin describes all its same-column candidates."""
    pins, contexts = [], {}
    previous = ""
    replaces = []
    for line in Path(__file__).with_name("mutant-regressions.txt").read_text(encoding="utf-8").splitlines():
        if line and not line.startswith("#"):
            pins.append(line)
            if replacements is not None:
                for old in replaces:
                    replacements[old] = line
            replaces.clear()
            if previous.startswith("# context: "):
                contexts[line] = previous.removeprefix("# context: ")
        if line.startswith("# replaces: "):
            replaces.append(line.removeprefix("# replaces: "))
        previous = line
    if replaces:
        sys.exit("A # replaces: record needs a replacement pin.")
    return pins, contexts


def column_context(names, sources):
    """Fingerprint tied expressions and adjacent source lines without their line numbers."""
    excerpts = []
    for path, line, col, _ in sorted(map(site_key, names)):
        if path not in sources:
            sources[path] = Path(path).read_text(encoding="utf-8").splitlines()
        excerpts.append((col, sources[path][max(0, line - 2):line + 1]))
    return hashlib.sha256(json.dumps(excerpts).encode()).hexdigest()[:20]


def _site_source(name):
    path, line, col, action = site_key(name)
    source = Path(path)
    if (not action or line < 1 or col < 1 or source.suffix != ".rs"
            or source.is_absolute() or ".." in source.parts or not source.is_file()
            or not source.resolve().is_relative_to(Path.cwd())):
        return None
    return source.read_text(encoding="utf-8").splitlines()


def _site_window(lines, index):
    return lines[max(0, index - 1):index + 2]


def _fingerprint(name, window):
    path, _, column, action = site_key(name)
    return hashlib.sha256(json.dumps([path, column, action, window]).encode()).hexdigest()[:20]


def site_proof(name):
    """Record the operation and its neighbors before line numbers can change."""
    lines = _site_source(name)
    index = site_key(name)[1] - 1
    if lines is None or index >= len(lines):
        return None
    # A sibling may become unique later if the original site is removed.
    window = _site_window(lines, index)
    if any(i != index and _site_window(lines, i) == window for i in range(len(lines))):
        return None
    return _fingerprint(name, window)


def map_proven_site(name, proof):
    """Relocate a unique unchanged site. The worker must also find it in cargo-mutants' list."""
    if not isinstance(proof, str) or not re.fullmatch(r"[0-9a-f]{20}", proof):
        return None
    if not isinstance(name, str) or not re.fullmatch(r"[^:]+:[1-9][0-9]{0,8}:[1-9][0-9]{0,8}: .+", name):
        return None
    lines = _site_source(name)
    if not lines:
        return None
    path, _, column, action = site_key(name)
    found = None
    for index in range(len(lines)):
        if _fingerprint(name, _site_window(lines, index)) == proof:
            if found is not None:
                return None
            found = f"{path}:{index + 1}:{column}:{action}"
    return found


def resolve_regressions(per_crate, regressions, *, strict=False, contexts=None):
    """A column alone cannot identify a moved expression. Broaden uncertain matches."""
    requested = {}
    for old in regressions:
        requested.setdefault(identity(old), set()).add(old)
    if not requested:
        return set()

    candidates = {key: {} for key in requested}
    for entries in per_crate.values():
        for name in entries:
            by_column = candidates.get(identity(name))
            if by_column is not None:
                by_column.setdefault(site_key(name)[2], set()).add(name)

    matched = set()
    sources = {}
    for key, by_column in candidates.items():
        sites = requested[key]
        if strict and not set(map(site_key, sites)).issubset(
            site_key(case) for group in by_column.values() for case in group
        ):
            sys.exit(f"Cannot account for every recorded site of {key}. Review renamed or removed sites manually.")
        # Only narrow the search if the complete group at each pinned column
        # is unchanged. Legacy records and issue lists require every candidate.
        columns = by_column.keys()
        if contexts and len(by_column) > 1:
            pinned = {old: site_key(old)[2] for old in sites}
            if all(column in by_column and old in contexts
                   and column_context(by_column[column], sources) == contexts[old]
                   for old, column in pinned.items()):
                columns = set(pinned.values())
        for column in columns:
            matched.update(by_column[column])
    return matched


def check_replay_sources(regressions, contexts, history, proofs, required, changed, list_full):
    """Detect a missing operation even if the same function still contains a matching sibling."""
    touched = set(changed)
    resolved = {identity(m) for m in required}
    pins = [p for p in regressions if site_key(p)[0] in touched]
    # A diff may contain only one tied expression. Check the complete source file
    # without adding any unchanged cases outside this lane's diff to the assignments.
    work = [p for p in pins if identity(p) not in resolved or p in contexts]
    relevant = [n for n in history if identity(n) in resolved]
    files = sorted({site_key(n)[0] for n in work + relevant})
    if not files:
        return
    full = list_full(files)
    present = {identity(n) for n in full}
    positions = {site_key(n) for n in full}
    groups = {}
    for n in full:
        groups.setdefault((identity(n), site_key(n)[2]), []).append(n)
    sources = {}
    for pin in work:
        key = identity(pin)
        if key not in present:
            print(f"Unmatched pin in a touched file (check for a rename or removal): {pin}", file=sys.stderr)
        elif key in resolved and pin in contexts:
            group = groups.get((key, site_key(pin)[2]), [])
            if column_context(group, sources) != contexts[pin]:
                sys.exit(f"Source changed for pinned case {pin}. Review the replacement and update its pin and context.")
    for old in relevant:
        # Legacy records still require all siblings. Newer cases carry a proof of the source.
        current = map_proven_site(old, proofs[old]) if old in proofs else old
        if current is None or site_key(current) not in positions:
            sys.exit(f"Cannot identify prior failure {old}. Review its replacement and record a # replaces: pin.")


def check_replacements(replacements, remapped, required, root, rust, windows_only):
    """Both plans run on Linux. Require the new pin in the lane that owns its line."""
    if not remapped:
        return
    positions = set(map(site_key, required))
    for old in sorted(remapped):
        replacement = replacements[old]
        path, line, *_ = site_key(replacement)
        if path in rust:
            only_windows = line in compiled_out(root, path, "linux") and line not in compiled_out(root, path, "windows")
            if only_windows != windows_only or site_key(replacement) in positions:
                continue
        sys.exit(f"Replacement must be a current required site: {replacement}")


def recent_costs(required, recent):
    """Allocate at most one second-stage allowance per distinct observed failure."""
    observations = {}
    for name in recent:
        observations.setdefault(identity(name), set()).add(site_key(name))
    if not observations:
        return set()

    groups = {}
    for name in required:
        key = identity(name)
        if key in observations:
            groups.setdefault(key, []).append(name)

    expensive = set()
    for key, names in groups.items():
        sites = observations[key]
        columns = {site[2] for site in sites}

        # Prefer the actual site, then the same column. Break any remaining ties
        # by source order so every runner prices the same work after a line move.
        def priority(name):
            site = site_key(name)
            return site not in sites, site[2] not in columns, site

        expensive.update(sorted(names, key=priority)[:len(sites)])
    return expensive


PR_WORK_SECONDS = 1000  # Reserve 500s of a 25-minute job for toolchain setup and pre-warming.


def plan_mutants(per_crate, max_mutants=0, per_shard=20, max_shards=40, seed="default",
                 regressions=(), history=(), shard_count=None, recent=None, contexts=None):
    ordered = {c: sorted(items, key=site_key) for c, items in sorted(per_crate.items())}
    total = sum(map(len, ordered.values()))
    sampled = stratified_sample(ordered, max_mutants, seed)
    required = resolve_regressions(ordered, regressions, contexts=contexts)
    required.update(resolve_regressions(ordered, history))
    expensive = recent_costs(required, history if recent is None else recent)
    selected = {}
    for crate, entries in ordered.items():
        chosen = required.union(sampled[crate])
        selected[crate] = [m for m in entries if m in chosen]
    effective = sum(map(len, selected.values()))
    size_by_time = shard_count is None and max_mutants > 0
    if shard_count is None:
        shard_count = min(max_shards, math.ceil(effective / per_shard))
    # Include setup duplicated at the actual cuts. Workers reproduce the frozen count.
    shards, loads = balance(selected, shard_count, expensive)
    while size_by_time and shard_count < min(max_shards, effective) and max(loads) > PR_WORK_SECONDS:
        shard_count += 1
        shards, loads = balance(selected, shard_count, expensive)
    # Workers independently enumerate the tree. Reject even a single shifted assignment.
    manifest = [[site_key(m) for items in shard.values() for m in items] for shard in shards]
    digest = hashlib.sha256(json.dumps([manifest, sorted(map(site_key, required))]).encode()).hexdigest()
    plan = {
        "total": total,
        "effective": effective,
        "sampled": total > effective,
        "required": len(required),
        "digest": digest,
        "seconds": loads,
        "shard_count": shard_count,
        "shards": list(range(shard_count)),
        "crates": {c: len(v) for c, v in selected.items() if v},
    }
    return plan, shards, required


def supports_two_stage(crate_name, target_kinds):
    """Whether `crate_name` benefits from a fast `--lib` Stage 1 before running integration/downstream suites."""
    kinds = set(target_kinds)
    return "lib" in kinds and ("test" in kinds or bool(LAYERED_TEST_PACKAGES.get(crate_name)))


def parse_mutant_loc(mutant_name):
    """Parse `(rel_path, line_number)` from a cargo-mutants listing entry, or `(None, None)`."""
    parts = mutant_name.split(":", 3)
    if len(parts) >= 2 and parts[1].isdigit():
        return parts[0].replace("\\", "/"), int(parts[1])
    return None, None


def filter_listed_mutants(
    mutants,
    *,
    include_lines=None,
    exclude_lines=None,
    include_patterns=(),
    exclude_patterns=(),
):
    """Post-filter `cargo mutants --list` output in Python.

    Works around `cargo-mutants@27.1.0` where `StructField` (`delete field ...`) mutants ignore
    `--re`/`examine_re` and `--exclude-re`/`exclude_re`, preventing cross-platform leaks in
    `--windows-only`/Linux runs, `--re` leaks, and `exclude_re` bypasses.
    """
    inc_compiled = [re.compile(p) for p in include_patterns]
    exc_compiled = [re.compile(p) for p in exclude_patterns]
    out = []
    for m in mutants:
        rel, lineno = parse_mutant_loc(m)
        if include_lines is not None:
            if rel is None or lineno not in include_lines.get(rel, ()):
                continue
        if exclude_lines and rel is not None and lineno in exclude_lines.get(rel, ()):
            continue
        if inc_compiled and not any(p.search(m) for p in inc_compiled):
            continue
        if exc_compiled and any(p.search(m) for p in exc_compiled):
            continue
        out.append(m)
    return out


def filter_to_expected(items, expected_set):
    """Keep only mutant names present in `expected_set` (drops shared-line `StructField` leaks)."""
    return [m for m in items if m in expected_set]


def write_examine_config(base_config_text, mutants, dest_path):
    """Write a cargo-mutants TOML config combining `base_config_text` with top-level `examine_re` entries."""
    parsed = tomllib.loads(base_config_text) if base_config_text.strip() else {}
    if "examine_re" in parsed:
        raise ValueError("base cargo-mutants config must not already define examine_re")
    patterns = ",\n".join(f"    {json.dumps('^' + re.escape(m) + '$')}" for m in mutants)
    block = f"examine_re = [\n{patterns}\n]\n"
    # Insert at top-level before any `[table]` header so `examine_re` is always a root key.
    lines = base_config_text.splitlines(keepends=True)
    insert_at = len(lines)
    for idx, line in enumerate(lines):
        if line.lstrip().startswith("["):
            insert_at = idx
            break
    head = "".join(lines[:insert_at])
    if head and not head.endswith("\n"):
        head += "\n"
    tail = "".join(lines[insert_at:])
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    dest_path.write_text(head + block + tail, encoding="utf-8")
    return dest_path


def write_scoped_diff(root, mutants, dest_path):
    """Write a minimal unified diff touching only the exact `(file, line)` pairs in `mutants`.

    Workaround for `cargo-mutants@27.1.0` where `StructField` (`delete field ...`) mutants bypass
    `--re`/`examine_re` filtering unless narrowed via `--in-diff`.
    """
    by_file = {}
    for m in mutants:
        rel, lineno = parse_mutant_loc(m)
        if rel is not None and lineno is not None:
            by_file.setdefault(rel, set()).add(lineno)
    chunks = []
    for rel in sorted(by_file):
        src_path = Path(root) / rel
        if not src_path.is_file():
            continue
        lines = src_path.read_text(encoding="utf-8").splitlines()
        file_hunks = []
        for lineno in sorted(by_file[rel]):
            if 1 <= lineno <= len(lines):
                file_hunks.append(f"@@ -{lineno},0 +{lineno},1 @@\n+{lines[lineno - 1]}\n")
        if file_hunks:
            chunks.append(f"--- a/{rel}\n+++ b/{rel}\n" + "".join(file_hunks))
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    dest_path.write_text("".join(chunks), encoding="utf-8")
    return dest_path


def build_mutants_command(
    jobs,
    out_dir,
    selection,
    chosen,
    crate_name,
    with_features,
    test_filter=None,
    *,
    lib_only=False,
    copy_target=False,
):
    """Assemble the `cargo mutants` argv for one crate."""
    if lib_only:
        suite_args = ["--", "--lib", "--no-tests=pass"]
        test_packages = ["--test-package", crate_name]
    else:
        suite_args = ["--", "-E", test_filter] if test_filter is not None else SUITE_ARGS.get(crate_name, [])
        test_packages = ["--test-package", crate_name]
        for extra_pkg in LAYERED_TEST_PACKAGES.get(crate_name, ()):
            test_packages.extend(["--test-package", extra_pkg])
    # cargo-mutants 27 times the baseline on the owner alone. An almost instant
    # storage suite would give the downstream packages just 20 seconds combined.
    # Keep automatic scaling for slower suites and respect an explicit local minimum.
    timeout_args = []
    if not lib_only and crate_name in LAYERED_TEST_PACKAGES and not os.environ.get("CARGO_MUTANTS_MINIMUM_TEST_TIMEOUT"):
        timeout_args = ["--minimum-test-timeout", "180"]
    copy_args = ["--copy-target", "true"] if copy_target else []
    return [
        "cargo", "mutants", "-j", jobs, "-o", str(out_dir),
        *copy_args, *timeout_args,
        *selection, *chosen,
        *test_packages, *with_features, *suite_args,
    ]


def format_scope_summary(args, *, sampled_info=None):
    """Describe what a run mutated for console output and the GitHub Actions step summary."""
    parts = ["Windows-only code" if args.windows_only else "the change"]
    if sampled_info and sampled_info.get("sampled"):
        parts.append(f"sampled {sampled_info['effective']}/{sampled_info['total']}")
    if args.shard:
        parts.append(f"shard {args.shard}")
    if args.files:
        parts.append(f"files: {', '.join(args.files)}")
    if args.patterns:
        parts.append(f"re: {', '.join(args.patterns)}")
    if args.test_filter is not None:
        parts.append(f"test-filter: {args.test_filter}")
    return ", ".join(parts)


def lines_of(path):
    return path.read_text().splitlines() if path.exists() else []


def _collect_damaged(results_dir):
    found = []
    outcomes_path = results_dir / "outcomes.json"
    if outcomes_path.exists():
        for outcome in json.loads(outcomes_path.read_text())["outcomes"]:
            log = results_dir / outcome.get("log_path", "")
            if outcome["summary"] == "Unviable" and log.is_file() and DAMAGED.search(log.read_text(errors="replace")):
                found.append(outcome["scenario"]["Mutant"]["name"])
    return found


def atomic_json(path, value):
    pending = path.with_suffix(".tmp")
    pending.write_text(json.dumps(value, sort_keys=True) + "\n", encoding="utf-8")
    pending.replace(path)


def save_failures(out, names):
    # Keep names first, even if collecting the source proofs is interrupted.
    cases = sorted(set(names))
    atomic_json(out / "failures.json", cases)
    atomic_json(out / "sites.json", {case: site_proof(case) for case in cases})


def attempt_id():
    return [os.environ.get(k) for k in ("GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT")]


def recover(out):
    """Finish an interrupted final stage. Ignore provisional Stage 1 misses."""
    marker = out / "pending.json"
    if not marker.is_file():
        return
    pending = json.loads(marker.read_text(encoding="utf-8"))
    if pending["attempt"] != attempt_id():
        return
    results = out / pending["crate"] / "mutants.out"
    expected = set(pending["cases"])
    cases = json.loads((out / "failures.json").read_text(encoding="utf-8"))
    missed = filter_to_expected(lines_of(results / "missed.txt"), expected)
    cases.extend(missed)
    save_failures(out, cases)
    # Persist complete text results before parsing possibly torn diagnostics.
    damaged = filter_to_expected(_collect_damaged(results), expected)
    if damaged:
        save_failures(out, cases + damaged)
    marker.unlink()
    return missed, damaged, filter_to_expected(lines_of(results / "timeout.txt"), expected)


def resume_key(args):
    # Rebases can produce identical patches on different trees. Never import or
    # export catches for dirty worktrees without a reliable tree identifier.
    if subprocess.check_output(["git", "status", "--porcelain"]):
        return None
    tree = subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], text=True).strip()
    return [tree, sys.platform, args.single_stage, args.test_filter, args.windows_only]


def parse_args(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("base")
    parser.add_argument("jobs", nargs="?", default="3")
    parser.add_argument("--shard", help="K/N: the Kth of N shares of the mutants")
    parser.add_argument("--windows-only", action="store_true")
    parser.add_argument("--resume", action="store_true", help="leave out what an earlier run of the same change caught")
    parser.add_argument("--file", dest="files", action="append", default=[],
                        help="restrict mutation to matching repo-relative path(s) or glob(s) in the diff")
    parser.add_argument("--re", dest="patterns", action="append", default=[],
                        help="pass --re PATTERN to cargo-mutants (cannot be combined with --windows-only)")
    parser.add_argument("--test-filter", help="cargo-nextest -E filter expression to run instead of the default suite filter")
    parser.add_argument("--plan", action="store_true",
                        help="list in-scope mutants, print dynamic sharding/sampling JSON plan, and exit without building")
    parser.add_argument("--max-mutants", type=int, default=0,
                        help="sample size before mandatory replays (0 = exhaustive)")
    parser.add_argument("--history", type=Path, default=os.environ.get("MUTANT_HISTORY_FILE") or None,
                        help="prior PR failures to replay in addition to this sample")
    parser.add_argument("--recent", type=Path, default=os.environ.get("MUTANT_RECENT_FILE") or None,
                        help="latest worker failures for cost estimates only (default: history)")
    parser.add_argument("--expect-plan", help="reject a worker selection that differs from the planner digest")
    parser.add_argument("--seed", default="default", help="deterministic seed for --max-mutants stratified sampling")
    parser.add_argument("--per-shard", type=int, default=20, help="target mutants per runner shard in --plan mode")
    parser.add_argument("--max-shards", type=int, default=40, help="maximum runner shards in --plan mode")
    parser.add_argument("--copy-target", action="store_true",
                        help="pass --copy-target true to cargo-mutants to reuse a pre-warmed target/ directory")
    parser.add_argument("--single-stage", action="store_true",
                        help="run full crate + layered suites on every mutant instead of two-stage (--lib then survivors)")
    parser.add_argument("--mutants-file",
                        help="require catches for the recorded cases listed in PATH (one per line) against HEAD")
    parser.add_argument("--exact-sites", action="store_true",
                        help="run only the exact current names in a verified issue manifest")
    parser.add_argument("--sites", type=Path, default=os.environ.get("MUTANT_SITES_FILE") or None,
                        help="source fingerprints for the prior PR failures")
    args = parser.parse_args(argv)
    if args.exact_sites and not args.mutants_file:
        parser.error("--exact-sites requires --mutants-file")
    if args.mutants_file and args.resume:
        parser.error("explicit verification always runs fresh, without --resume")
    if args.windows_only and args.patterns:
        parser.error("--re cannot be combined with --windows-only (cargo-mutants ORs multiple --re filters)")
    if args.mutants_file and (args.files or args.patterns or args.windows_only):
        parser.error("--mutants-file cannot be combined with --file, --re, or --windows-only")
    if any(not item.strip() for item in args.files):
        parser.error("--file must not be empty")
    if any(not item.strip() for item in args.patterns):
        parser.error("--re must not be empty")
    if args.test_filter is not None and not args.test_filter.strip():
        parser.error("--test-filter must not be empty")
    if args.max_mutants < 0:
        parser.error("--max-mutants must be >= 0")
    if args.per_shard <= 0:
        parser.error("--per-shard must be > 0")
    if args.max_shards <= 0:
        parser.error("--max-shards must be > 0")
    if args.shard:
        try:
            parse_shard_spec(args.shard)
        except ValueError as err:
            parser.error(str(err))
    return args


def _list_crate_mutants(
    base_config_path,
    diff_path,
    files,
    platform_args,
    re_args,
    with_features,
    env,
    *,
    include_lines=None,
    exclude_lines=None,
    include_patterns=(),
    exclude_patterns=(),
):
    diff_args = ["--in-diff", str(diff_path)] if diff_path is not None else []
    res = subprocess.run(
        [
            "cargo", "mutants", "--colors", "never", "--list",
            "--config", str(base_config_path),
            *diff_args,
            *(arg for file in files for arg in ("--file", file)),
            *platform_args, *re_args, *with_features,
        ],
        env=env,
        capture_output=True,
        text=True,
    )
    if res.returncode != 0:
        sys.stderr.write(res.stderr)
        sys.exit(f"cargo-mutants --list failed with exit code {res.returncode}")
    listed = [line for line in res.stdout.splitlines() if line.strip()]
    return filter_listed_mutants(
        listed,
        include_lines=include_lines,
        exclude_lines=exclude_lines,
        include_patterns=include_patterns,
        exclude_patterns=exclude_patterns,
    )


def main(argv=None):
    if (sys.argv[1:] if argv is None else argv) == ["--recover"]:
        recover(Path("target/mutants-in-diff"))
        return
    args = parse_args(argv)
    root = Path.cwd()
    out = root / "target/mutants-in-diff"
    if args.mutants_file:
        out = out / "explicit"
    out.mkdir(parents=True, exist_ok=True)

    metadata = json.loads(subprocess.check_output(["cargo", "metadata", "--no-deps", "--format-version", "1"]))
    crates = sorted(
        (
            p["name"],
            Path(p["manifest_path"]).parent.relative_to(root).as_posix(),
            p["features"],
            sorted({k for t in p.get("targets", []) for k in t.get("kind", [])}),
        )
        for p in metadata["packages"]
    )
    assert crates, "the workspace names no crate"
    crates_3 = [(name, path, features) for name, path, features, _ in crates]

    same_change = False
    diff = None
    include_lines = None
    exclude_lines = {}
    platform_args = []
    target_mutants_set = None

    if args.mutants_file:
        raw_lines = [
            ln.strip()
            for ln in Path(args.mutants_file).read_text(encoding="utf-8").splitlines()
            if ln.strip() and not ln.strip().startswith("#")
        ]
        target_mutants_set = set(raw_lines)
        if not target_mutants_set:
            sys.exit("An empty mutant list cannot verify an issue.")
        rust = sorted({
            rel
            for m in raw_lines
            if (rel := parse_mutant_loc(m)[0]) is not None and (root / rel).exists()
        })
        host_platform = "windows" if sys.platform == "win32" else ("macos" if sys.platform == "darwin" else "linux")
        exclude_lines = {path: numbers for path in rust if (numbers := compiled_out(root, path, host_platform))}
        platform_args = [arg for path, numbers in exclude_lines.items() for arg in ("--exclude-re", lines_pattern(path, numbers))]
        crates_by_spec = sorted(crates_3, key=lambda item: len(item[1]), reverse=True)
        crate_files = {name: [] for name, _, _ in crates_3}
        for rel in rust:
            owner = _owner_crate(rel, crates_by_spec)
            if owner is not None and rel not in crate_files[owner]:
                crate_files[owner].append(rel)
    else:
        change = subprocess.check_output(["git", "diff", f"{args.base}...HEAD"])
        if args.plan:
            # Never touch `branch.diff` or cached catches during `--plan` (prevents stale `--resume`).
            diff = out / "plan.diff"
            diff.write_bytes(change)
        else:
            diff = out / "branch.diff"
            # What an earlier run caught holds only for the diff it was caught in
            cache = out / "resume.json"
            key = resume_key(args)
            same_change = (key is not None and diff.exists() and diff.read_bytes() == change
                           and cache.is_file() and json.loads(cache.read_text(encoding="utf-8")) == key)
            if not same_change:
                # Forgotten before the diff is written: a run of the new diff that is stopped before it has kept anything would
                # otherwise find the diff its own on a resume, and the last diff's catches beside it
                for kept in out.glob("*/caught.txt"):
                    kept.unlink()
                for results in out.glob("*/mutants.out"):
                    shutil.rmtree(results, ignore_errors=True)
                for stage1 in out.glob("*/stage1"):
                    shutil.rmtree(stage1, ignore_errors=True)
            diff.write_bytes(change)
            atomic_json(cache, key)
        changed = subprocess.check_output(["git", "diff", "--name-only", "--no-renames", f"{args.base}...HEAD"], text=True).split()

        rust = [path for path in changed if path.endswith(".rs") and (root / path).exists()]
        if args.windows_only:
            # Only what compiles on Windows and not on Linux
            only_windows = {path: compiled_out(root, path, "linux") - compiled_out(root, path, "windows") for path in rust}
            only_windows = {path: numbers for path, numbers in only_windows.items() if numbers}
            scope = sorted(only_windows)
            include_lines = only_windows
            platform_args = [arg for path, numbers in only_windows.items() for arg in ("--re", lines_pattern(path, numbers))]
        else:
            scope = None
            host_platform = "windows" if sys.platform == "win32" else ("macos" if sys.platform == "darwin" else "linux")
            exclude_lines = {path: numbers for path in rust if (numbers := compiled_out(root, path, host_platform))}
            platform_args = [arg for path, numbers in exclude_lines.items() for arg in ("--exclude-re", lines_pattern(path, numbers))]

        try:
            crate_files = select_crate_files(crates_3, rust, scope, args.files, root=root)
            validate_test_filter_scope(crate_files, args.test_filter)
        except ValueError as error:
            sys.exit(str(error))

    has_work = any(crate_files.values())

    if has_work and not args.plan and not os.environ.get("CI"):
        tmp_dir = tempfile.gettempdir()
        swept = sweep_orphaned_copies(Path(tmp_dir))
        if swept:
            print(f"Swept {len(swept)} orphaned cargo-mutants temp director{'y' if len(swept) == 1 else 'ies'} in {tmp_dir}")
        free = shutil.disk_usage(tmp_dir).free
        if free < FLOOR:
            sys.exit(f"{tmp_dir} has {free / (1 << 30):.1f} GB free, less than the {FLOOR >> 30} GB a mutation "
                     "run's copies build in: free space first, `cargo xtask sweep` among the ways")

    # cargo-mutants builds each job's copy of the tree in a directory of its own; a CARGO_TARGET_DIR from the caller would
    # put every copy's build in one, where a job can run another's test binary and report a caught mutant as missed
    env = {key: value for key, value in os.environ.items() if key != "CARGO_TARGET_DIR"}
    # Keep xtask's debug build artifacts outside `<repo>/target/` when `--copy-target` is active so workers
    # never copy bloated `target/debug/` directories.
    xtask_env = (
        {**env, "CARGO_TARGET_DIR": str(Path(tempfile.gettempdir()) / "elmdb-xtask-target")}
        if args.copy_target
        else env
    )
    base_config_path = (
        Path(subprocess.check_output(["cargo", "xtask", "mutant-exclusions"], env=xtask_env, text=True).strip())
        if has_work
        else None
    )
    base_config_text = base_config_path.read_text(encoding="utf-8") if base_config_path is not None else ""
    base_exclude_re = tomllib.loads(base_config_text).get("exclude_re", []) if base_config_text.strip() else []
    re_args = [arg for pattern in args.patterns for arg in ("--re", pattern)]

    crate_features_args = {}
    for name, _, features, _ in crates:
        feat_args = []
        if "diagnostics" in features:
            feat_args.append(f"{name}/diagnostics")
        if "failpoints" in features:
            feat_args.append("failpoints")
        crate_features_args[name] = ["--features", ",".join(feat_args)] if feat_args else []

    # List exact in-scope mutants per touched crate (~0.2s/crate, zero compilation) so planning,
    # stratified sampling, cost-balanced sharding, and two-stage execution all operate over one exact list.
    per_crate_all = {}
    if has_work:
        for name, _, _, _ in crates:
            files = crate_files[name]
            if not files:
                continue
            listed = _list_crate_mutants(
                base_config_path,
                diff,
                files,
                platform_args,
                re_args,
                crate_features_args[name],
                env,
                include_lines=include_lines,
                exclude_lines=exclude_lines,
                include_patterns=args.patterns,
                exclude_patterns=base_exclude_re,
            )
            per_crate_all[name] = listed

    contexts = None
    replacements = {}
    unconfirmed = []
    if target_mutants_set is not None:
        if args.exact_sites:
            # Keep a renamed or excluded case open without blocking unrelated issues on this shard.
            targets = {site_key(n): n for n in target_mutants_set}
            regressions = {n for rows in per_crate_all.values() for n in rows if site_key(n) in targets}
            unconfirmed = sorted(targets[key] for key in targets.keys() - set(map(site_key, regressions)))
            if args.plan and unconfirmed:
                sys.exit(f"Cannot plan missing sites: {unconfirmed}")
        else:
            regressions = resolve_regressions(per_crate_all, target_mutants_set, strict=True)
        per_crate_all = {c: [m for m in rows if m in regressions] for c, rows in per_crate_all.items()}
    else:
        regressions, contexts = load_pins(replacements)
    history = json.loads(args.history.read_text(encoding="utf-8")) if args.history else []
    remapped = set(history).intersection(replacements)
    history = [case for case in history if case not in remapped]
    recent = json.loads(args.recent.read_text(encoding="utf-8")) if args.recent else None
    index, count = parse_shard_spec(args.shard) if args.shard else (0, 1)
    plan_info, shards, required = plan_mutants(
        per_crate_all, args.max_mutants, args.per_shard, args.max_shards, args.seed,
        regressions, history, shard_count=None if args.plan else count, recent=recent, contexts=contexts,
    )
    if args.plan:
        resolved = {identity(m) for m in required}
        if contexts is not None and not (args.patterns or args.files):
            def list_full(paths):
                files = sorted(set(paths).intersection(rust))
                if not files or base_config_path is None:
                    return []
                return _list_crate_mutants(base_config_path, None, files, [], [], [], env,
                                           exclude_patterns=base_exclude_re)

            proofs = json.loads(args.sites.read_text(encoding="utf-8")) if args.sites else {}
            # Check every replay in its own lane. Report missing pins just once.
            pins = [p for p in regressions if identity(p) in resolved] if args.windows_only else regressions
            check_replay_sources(pins, contexts, history, proofs, required, changed, list_full)
            check_replacements(replacements, remapped, required, root, rust, args.windows_only)
        for case in sorted({identity(m) for m in history} - resolved):
            print(f"Prior failure outside this lane's current diff: {case}", file=sys.stderr)
        print(json.dumps(plan_info))
        return
    if args.expect_plan and args.expect_plan != plan_info["digest"]:
        sys.exit("The shard assignments changed since planning. Refusing to report incomplete coverage.")
    assigned_by_crate = shards[index]
    if plan_info["sampled"]:
        print(
            f"Sampled {plan_info['effective']} of {plan_info['total']} mutants "
            f"(seed {args.seed}; full exhaustive sweep runs post-merge on main)",
            flush=True,
        )

    missed, timeouts, damaged = [], [], []
    verified = set()
    pending = out / "pending.json"
    pending.unlink(missing_ok=True)
    (out / "summary.json").unlink(missing_ok=True)
    save_failures(out, [])

    def run_final(crate, cmd, expected):
        atomic_json(pending, {"attempt": attempt_id(), "crate": crate, "cases": sorted(expected)})
        try:
            return subprocess.run(cmd, env=env)
        finally:
            # The workflow repeats this after a hard stop, before uploading the shard.
            final_missed, final_damaged, final_timeouts = recover(out)
            missed.extend(final_missed)
            damaged.extend(final_damaged)
            timeouts.extend(final_timeouts)

    for name, _, _, target_kinds in crates:
        files = crate_files[name]
        assigned = assigned_by_crate.get(name, [])
        if not files or not assigned:
            continue
        with_features = crate_features_args[name]
        results = out / name / "mutants.out"
        stage1_dir = out / name / "stage1"
        kept = out / name / "caught.txt"
        # Raw cargo output can contain extra cases sharing the same source line.
        caught = set(lines_of(kept)) if same_change else set()
        if args.resume and caught:
            assigned = [m for m in assigned if m not in caught]
            print(f"{name}: {len(assigned)} mutants left", flush=True)
            if not assigned:
                continue

        for old in (results, stage1_dir):
            if old.exists():
                shutil.rmtree(old)
        # A fresh attempt supersedes its old catches even if the process stops
        # before it writes outcomes. Preserve catches belonging to other shards.
        if not caught.isdisjoint(assigned):
            caught.difference_update(assigned)
            kept.write_text("".join(f"{mutant}\n" for mutant in sorted(caught)))

        use_two_stage = (
            not args.single_stage
            and args.test_filter is None
            and supports_two_stage(name, target_kinds)
        )
        file_args = [arg for file in files for arg in ("--file", file)]
        assigned_set = set(assigned)
        caught_now = set()

        if use_two_stage:
            # Stage 1: fast owning-crate `--lib` unit tests only (kills ~85-90% without compiling downstream suites).
            stage1_cfg = write_examine_config(base_config_text, assigned, out / name / "stage1.toml")
            stage1_diff = write_scoped_diff(root, assigned, out / name / "stage1.diff")
            stage1_sel = ["--config", str(stage1_cfg), "--in-diff", str(stage1_diff), *file_args]
            cmd1 = build_mutants_command(
                args.jobs, stage1_dir, stage1_sel, [], name, with_features,
                lib_only=True, copy_target=args.copy_target,
            )
            print(f"[{name}] Stage 1 (--lib unit tests): {len(assigned)} mutant(s)", flush=True)
            run1 = subprocess.run(cmd1, env=env)
            s1_out = stage1_dir / "mutants.out"
            s1_caught = set(filter_to_expected(lines_of(s1_out / "caught.txt"), assigned_set))
            caught_now.update(s1_caught)
            # Persist Stage-1 catches immediately so `--resume` never loses them if Stage 1/2 stops early.
            kept.parent.mkdir(parents=True, exist_ok=True)
            kept.write_text("".join(f"{mutant}\n" for mutant in sorted(caught | s1_caught)))
            s1_missed = filter_to_expected(lines_of(s1_out / "missed.txt"), assigned_set)
            s1_timeouts = filter_to_expected(lines_of(s1_out / "timeout.txt"), assigned_set)
            s1_damaged = filter_to_expected(_collect_damaged(s1_out), assigned_set)
            unviable = set(filter_to_expected(lines_of(s1_out / "unviable.txt"), assigned_set))
            timeouts += s1_timeouts
            damaged += s1_damaged
            if s1_damaged:
                save_failures(out, missed + damaged)
            if run1.returncode not in TESTED:
                sys.exit(f"cargo-mutants Stage 1 failed for {name} with exit code {run1.returncode}")

            if s1_missed:
                # Stage 2: run full crate + LAYERED_TEST_PACKAGES ONLY on Stage-1 survivors.
                s1_missed_set = set(s1_missed)
                stage2_cfg = write_examine_config(base_config_text, s1_missed, out / name / "stage2.toml")
                stage2_diff = write_scoped_diff(root, s1_missed, out / name / "stage2.diff")
                stage2_sel = ["--config", str(stage2_cfg), "--in-diff", str(stage2_diff), *file_args]
                cmd2 = build_mutants_command(
                    args.jobs, out / name, stage2_sel, [], name, with_features,
                    lib_only=False, copy_target=args.copy_target,
                )
                print(
                    f"[{name}] Stage 2 (full + layered suites): {len(s1_missed)} Stage-1 survivor(s) "
                    f"(Stage 1 caught {len(s1_caught)})",
                    flush=True,
                )
                run2 = run_final(name, cmd2, s1_missed_set)
                s2_caught = set(filter_to_expected(lines_of(results / "caught.txt"), s1_missed_set))
                # A shared-line field mutation outside this stage cannot fill a gap in Stage 1.
                unviable.update(filter_to_expected(lines_of(results / "unviable.txt"), s1_missed_set))
                caught_now.update(s2_caught)
                all_caught = caught | s1_caught | s2_caught
                kept.write_text("".join(f"{mutant}\n" for mutant in sorted(all_caught)))
                if run2.returncode not in TESTED:
                    sys.exit(f"cargo-mutants Stage 2 failed for {name} with exit code {run2.returncode}")
            else:
                print(
                    f"[{name}] Stage 1 finished ({len(s1_caught)} caught, {len(s1_timeouts)} timeout(s), "
                    f"{len(s1_damaged)} untested); skipping Stage 2",
                    flush=True,
                )
        else:
            run_cfg = write_examine_config(base_config_text, assigned, out / name / "run.toml")
            run_diff = write_scoped_diff(root, assigned, out / name / "run.diff")
            selection = ["--config", str(run_cfg), "--in-diff", str(run_diff), *file_args]
            cmd = build_mutants_command(
                args.jobs, out / name, selection, [], name, with_features, args.test_filter,
                lib_only=False, copy_target=args.copy_target,
            )
            run = run_final(name, cmd, assigned_set)
            s_caught = set(filter_to_expected(lines_of(results / "caught.txt"), assigned_set))
            unviable = set(filter_to_expected(lines_of(results / "unviable.txt"), assigned_set))
            caught_now.update(s_caught)
            kept.parent.mkdir(parents=True, exist_ok=True)
            kept.write_text("".join(f"{mutant}\n" for mutant in sorted(caught | s_caught)))
            if run.returncode not in TESTED:
                sys.exit(f"cargo-mutants failed for {name} with exit code {run.returncode}")

        # A successful invocation can select fewer cases than the planner listed. Every assignment
        # needs a terminal outcome. A Stage 1 miss alone leaves Stage 2 unaccounted for.
        unreported = assigned_set.difference(caught_now, missed, timeouts, damaged, unviable)
        # Replays require a catch even where an ordinary assignment permits a timeout or unviable build.
        unconfirmed.extend(sorted(unreported | ((required & assigned_set) - caught_now)))
        verified.update(caught_now)

    summary_data = {"missed": missed, "timeouts": timeouts, "damaged": damaged, "unconfirmed": unconfirmed}
    if target_mutants_set is not None:
        summary_data["verified"] = sorted(verified - set(missed + damaged + timeouts))
    (out / "summary.json").write_text(json.dumps(summary_data, indent=2) + "\n", encoding="utf-8")

    what = format_scope_summary(args, sampled_info=plan_info)
    if not has_work and args.windows_only:
        print("No Windows-only code matched the --file filter" if args.files
              else "The change holds no Windows-only code to mutate")
    print(f"{len(missed)} missed, {len(timeouts)} timeouts ({what})")
    for line in missed:
        print(f"MISSED  {line}")
    for line in timeouts:
        print(f"TIMEOUT {line}")
    for line in damaged:
        print(f"UNTESTED {line}")
    for line in unconfirmed:
        print(f"UNCONFIRMED  {line}")
    if damaged:
        print(f"{len(damaged)} mutants were never tested: the tree they were built in lacked a file. Run again with --resume")

    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        for line in missed:
            file, number, _ = line.split(":", 2)
            print(f"::error file={file},line={number},title=Missed mutant::{line}")
        for line in damaged:
            file, number, _ = line.split(":", 2)
            print(f"::error file={file},line={number},title=Untested mutant::{line}")
        with open(summary, "a", encoding="utf-8") as written:
            written.write(
                f"## Mutants in {what}\n\n{len(missed)} missed, {len(timeouts)} timeouts, {len(damaged)} untested\n\n"
            )
            if plan_info["sampled"]:
                written.write(
                    f"> Deterministic stratified sample of **{plan_info['effective']} / {plan_info['total']}** mutants "
                    f"(seed `{args.seed}`). Exhaustive mutation sweep runs asynchronously on `main`.\n\n"
                )
            for heading, lines in (("Missed", missed), ("Untested", damaged), ("Timeouts", timeouts), ("Unconfirmed assignments", unconfirmed)):
                if lines:
                    written.write(f"### {heading}\n\n" + "".join(f"- `{line}`\n" for line in lines) + "\n")

    # A survivor fails the run: kill it with a test, or name it in a `// mutant-skip:` with why it is equivalent
    sys.exit(1 if missed or damaged or unconfirmed else 0)


if __name__ == "__main__":
    main()
