use std::path::{Path, PathBuf};
use std::process::Command;

use crate::toml_util::{collect_used_workspace_deps, parse_workspace_dependency_keys, parse_workspace_members, table};
use crate::{generate, generated_dir};

/// Fails when root `Cargo.toml`'s `[workspace.dependencies]` declares a dependency that no workspace member
/// references via `workspace = true`.
pub(crate) fn check_workspace_deps(root: &Path) -> Result<(), String> {
    let root_manifest_path = root.join("Cargo.toml");
    let root_text =
        std::fs::read_to_string(&root_manifest_path).map_err(|e| format!("{}: {e}", root_manifest_path.display()))?;
    let declared = parse_workspace_dependency_keys(&root_text);
    let members = parse_workspace_members(&root_text);
    if members.is_empty() {
        return Err("root Cargo.toml lists no [workspace] members".to_owned());
    }
    let mut used = std::collections::BTreeSet::new();
    for member in &members {
        let member_manifest = root.join(member).join("Cargo.toml");
        let text =
            std::fs::read_to_string(&member_manifest).map_err(|e| format!("{}: {e}", member_manifest.display()))?;
        collect_used_workspace_deps(&text, &mut used);
    }
    let unused: Vec<&String> = declared.difference(&used).collect();
    if unused.is_empty() {
        return Ok(());
    }
    Err(format!(
        "unused [workspace.dependencies] in Cargo.toml: {unused:?}; remove dead entries or reference them from a member crate"
    ))
}

/// The cargo-about release the notices are written with: another may render the same licenses differently, so
/// `check-notices` would fail on a file nothing changed
pub(crate) const CARGO_ABOUT: &str = "0.9.3";

/// The repository's license files, which the npm package carries copies of beside its .node files
pub(crate) const PACKAGED_LICENSES: [&str; 2] = ["LICENSE-MIT", "LICENSE-APACHE"];

/// The crates' licenses and notices, which cargo-about writes from `about.toml` and `about.hbs`
pub(crate) const CRATE_NOTICES: &str = "THIRD-PARTY-NOTICES";

/// The Rust standard library's notices, the pinned toolchain's own `share/doc/rust/COPYRIGHT-library.html`
pub(crate) const RUST_LIBRARY_NOTICES: &str = "COPYRIGHT-rust-library.html";

/// Everything `notices` writes into the npm package, by file name: the crates' notices, the Rust standard library's,
/// and the copies of the repository's license files. All of it is read before anything is written, so a run that fails
/// leaves the committed files as they were, and the notices' line endings are `\n` whatever the platform's, as
/// `.gitattributes` keeps them in a checkout, since `check-notices` compares bytes.
pub(crate) fn notices(root: &Path) -> Result<Vec<(String, Vec<u8>)>, String> {
    let node = root.join("crates/elmdb-node");
    let read = |path: &Path| std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()));
    let mut files = vec![(CRATE_NOTICES.to_owned(), crate_notices(root, &node)?)];
    let sysroot = Command::new("rustc")
        .args(["--print", "sysroot"])
        .current_dir(root)
        .output()
        .map_err(|e| format!("rustc didn't run: {e}"))?;
    if !sysroot.status.success() {
        return Err(format!("rustc --print sysroot failed:\n{}", String::from_utf8_lossy(&sysroot.stderr)));
    }
    let sysroot = PathBuf::from(String::from_utf8_lossy(&sysroot.stdout).trim());
    let rust_library = read(&sysroot.join("share/doc/rust/COPYRIGHT-library.html"))?;
    files.push((
        RUST_LIBRARY_NOTICES.to_owned(),
        String::from_utf8_lossy(&rust_library).replace("\r\n", "\n").into_bytes(),
    ));
    for name in PACKAGED_LICENSES {
        files.push((name.to_owned(), read(&root.join(name))?));
    }
    Ok(files)
}

/// cargo-about's rendering of `about.hbs`: it reads the binding's dependency tree from the lockfile, without the
/// network, for each target the npm package ships for, so a dependency only one platform builds is listed, with line
/// endings made `\n`, as some crates' license files have `\r\n`. It fails on a dependency whose license it can't
/// establish or that `about.toml` doesn't accept, and so does this on any warning: cargo-about only warns of a
/// clarification whose file no longer matches its checksum, and drops it, which would omit a crate's required license
/// notice from `THIRD-PARTY-NOTICES`.
pub(crate) fn crate_notices(root: &Path, node: &Path) -> Result<Vec<u8>, String> {
    let version = Command::new(env!("CARGO"))
        .args(["about", "--version"])
        .output()
        .map_err(|e| format!("cargo about didn't run: {e}"))?;
    let version = String::from_utf8_lossy(&version.stdout);
    if version.split_whitespace().last() != Some(CARGO_ABOUT) {
        return Err(format!(
            "The notices are written with cargo-about {CARGO_ABOUT}, and this machine has {}; install it with \
             `cargo install --locked --features cli cargo-about@{CARGO_ABOUT}`",
            if version.trim().is_empty() { "none" } else { version.trim() }
        ));
    }
    let manifest = node.join("package.json");
    let package: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&manifest).map_err(|e| format!("{}: {e}", manifest.display()))?)
            .map_err(|e| format!("{}: {e}", manifest.display()))?;
    let targets: Vec<&str> = package["napi"]["targets"]
        .as_array()
        .ok_or_else(|| format!("{} has no napi.targets", manifest.display()))?
        .iter()
        .map(|target| target.as_str().ok_or_else(|| format!("a napi target in {} isn't a string", manifest.display())))
        .collect::<Result<_, _>>()?;
    let rendered = tempfile::tempdir().map_err(|e| e.to_string())?;
    let out = rendered.path().join(CRATE_NOTICES);
    let mut command = Command::new(env!("CARGO"));
    command.args(["about", "generate", "--frozen", "--fail", "--manifest-path"]);
    command.arg(node.join("Cargo.toml")).arg("--config").arg(node.join("about.toml"));
    for target in targets {
        command.args(["--target", target]);
    }
    let output = command
        .arg("--output-file")
        .arg(&out)
        .arg(node.join("about.hbs"))
        .current_dir(root)
        .output()
        .map_err(|e| format!("cargo about didn't run: {e}"))?;
    let log = String::from_utf8_lossy(&output.stderr);
    if !output.status.success() || log.contains("WARN") || log.contains("ERROR") {
        return Err(format!(
            "cargo about failed or warned; it reads the crates offline, which `cargo fetch --locked` fetches:\n{log}"
        ));
    }
    let text = std::fs::read_to_string(&out).map_err(|e| format!("{}: {e}", out.display()))?;
    Ok(text.replace("\r\n", "\n").into_bytes())
}

pub(crate) fn write_notices(root: &Path) -> Result<(), String> {
    let node = root.join("crates/elmdb-node");
    for (name, contents) in notices(root)? {
        std::fs::write(node.join(&name), contents).map_err(|e| format!("{name}: {e}"))?;
    }
    Ok(())
}

/// Fails when a file `notices` writes differs from the npm package's, or when the package's `files` doesn't list it,
/// which leaves it out of the package
pub(crate) fn check_notices(root: &Path) -> Result<(), String> {
    let node = root.join("crates/elmdb-node");
    let manifest = node.join("package.json");
    let package: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&manifest).map_err(|e| format!("{}: {e}", manifest.display()))?)
            .map_err(|e| format!("{}: {e}", manifest.display()))?;
    let listed: Vec<&str> =
        package["files"].as_array().map(|files| files.iter().filter_map(|f| f.as_str()).collect()).unwrap_or_default();
    let mut stale = Vec::new();
    for (name, contents) in notices(root)? {
        if std::fs::read(node.join(&name)).ok().as_deref() != Some(contents.as_slice()) {
            stale.push(format!("crates/elmdb-node/{name} differs from what `cargo xtask notices` writes"));
        }
        if !listed.contains(&name.as_str()) {
            stale.push(format!("{} doesn't list {name} in its files, so npm leaves it out", manifest.display()));
        }
    }
    if stale.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "The npm package's notices are stale; run `cargo xtask notices`, and list what it writes in package.json's \
             files, and commit:\n  {}",
            stale.join("\n  ")
        ))
    }
}

/// The cargo-deny CI installs (`.github/workflows/ci.yml`, `advisories.yml`), which the install hint names
pub(crate) const CARGO_DENY: &str = "0.21.0";

/// `deny.toml`'s checks, through `cargo`: no banned crate, none from a git repository or a registry other than
/// crates.io, and none with a RustSec advisory `deny.toml` doesn't ignore. The advisories are read from the network.
/// The checks are named, since `deny.toml` leaves licenses to `about.toml` and a bare `cargo deny check` would fail
/// every crate on its license.
pub(crate) fn check_deny(cargo: &str, root: &Path) -> Result<(), String> {
    let version = Command::new(cargo).args(["deny", "--version"]).output().ok().filter(|out| out.status.success());
    let version = version.map(|out| String::from_utf8_lossy(&out.stdout).trim().to_owned());
    if version.as_deref().and_then(|v| v.split_whitespace().last()) != Some(CARGO_DENY) {
        return Err(format!(
            "deny.toml is checked with cargo-deny {CARGO_DENY}, as CI checks it, and this machine has {}: cargo \
             install --locked cargo-deny@{CARGO_DENY}",
            version.as_deref().unwrap_or("none")
        ));
    }
    let deny = |checks: &[&str]| {
        Command::new(cargo)
            .args(["deny", "check"])
            .args(checks)
            .current_dir(root)
            .output()
            .map_err(|e| format!("cargo deny didn't run: {e}"))
    };
    let said = |out: &std::process::Output| {
        format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr))
    };
    let offline = deny(&["bans", "sources"])?;
    if !offline.status.success() {
        return Err(format!("cargo deny check bans sources failed ({}):\n{}", offline.status, said(&offline)));
    }
    // The advisories are read from RustSec's database, which cargo-deny fetches at each run. A machine that can't
    // reach it has read none: that is said and passed over, as what else this machine can't run is, since CI reads
    // them on every change to the lockfile and each day
    let advisories = deny(&["advisories"])?;
    let printed = said(&advisories);
    match advisories.status.success() {
        true => Ok(()),
        false if advisory_database_unreachable(&printed) => {
            eprintln!("  the RustSec advisories weren't read: their database couldn't be fetched. CI reads them");
            Ok(())
        }
        false => Err(format!("cargo deny check advisories failed ({}):\n{printed}", advisories.status)),
    }
}

/// Whether what `cargo deny check advisories` printed says it failed to fetch the database, and found no advisory
pub(crate) fn advisory_database_unreachable(printed: &str) -> bool {
    printed.contains("failed to fetch advisory database") && !printed.contains("error[")
}

pub(crate) fn check_generated() -> Result<(), String> {
    let fresh = tempfile::tempdir().map_err(|e| e.to_string())?;
    generate::write(fresh.path())?;
    let stale = generate::differences(fresh.path(), &generated_dir())?;
    if stale.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "The generated TypeScript is stale; run `cargo xtask generate` and commit the result:\n  {}",
            stale.join("\n  ")
        ))
    }
}

/// The workspace's `Cargo.toml`, the binding's `package.json` and EARS' hold one version, and EARS' peer `elmdb` is
/// exactly it. EARS is built against one binding's protocol and a process holds one binding, so the pair is released
/// at one version, and the peer, an exact version and no range, lets npm install EARS beside that binding alone. The
/// binding's binaries are its platform packages, one per target (`scripts/release-pack.mjs`), packed at its version,
/// so its `optionalDependencies` name each at exactly that version, which napi's loader takes the binary from; and
/// `napi.targets` matches `deny.toml`'s `[graph].targets` and `.github/workflows/release.yml`'s build, SBOM and smoke
/// matrices so adding or removing a target never drifts silently.
pub(crate) fn check_versions(root: &Path) -> Result<(), String> {
    let read = |path: &str| std::fs::read_to_string(root.join(path)).map_err(|e| format!("{path}: {e}"));
    let json = |path: &str| -> Result<serde_json::Value, String> {
        serde_json::from_str(&read(path)?).map_err(|e| format!("{path}: {e}"))
    };
    let binding = json("crates/elmdb-node/package.json")?;
    let mut problems = version_mismatches(&read("Cargo.toml")?, &binding, &json("packages/ears/package.json")?);
    problems.extend(target_parity_mismatches(&binding, &read("deny.toml")?, &read(".github/workflows/release.yml")?));
    match problems.is_empty() {
        true => Ok(()),
        false => Err(format!(
            "The binding and EARS are released as a pair, at the version Cargo.toml's [workspace.package] holds, with \
             one target list across package.json, deny.toml and release.yml:\n  {}",
            problems.join("\n  ")
        )),
    }
}

/// What of the binding's and EARS' manifests doesn't name the workspace's version, each said with the fix
pub(crate) fn version_mismatches(
    workspace: &str,
    binding: &serde_json::Value,
    ears: &serde_json::Value,
) -> Vec<String> {
    let cargo = table(workspace, "[workspace.package]")
        .find_map(|line| line.strip_prefix("version = \"")?.strip_suffix('"'))
        .map(str::to_owned);
    let Some(cargo) = cargo else {
        return vec!["Cargo.toml's [workspace.package] holds no `version = \"…\"`".to_owned()];
    };
    let held = [
        ("crates/elmdb-node/package.json's `version`", &binding["version"]),
        ("packages/ears/package.json's `version`", &ears["version"]),
        ("packages/ears/package.json's `peerDependencies.elmdb`", &ears["peerDependencies"]["elmdb"]),
    ];
    let mut problems: Vec<String> = held
        .into_iter()
        .filter(|(_, value)| value.as_str() != Some(cargo.as_str()))
        .map(|(what, value)| format!("{what} is {value}, and is to be \"{cargo}\""))
        .collect();
    problems.extend(platform_package_mismatches(&cargo, binding));
    problems
}

/// Each target's platform, which names its package `<napi.packageName>-<platform>` as napi's loader requires it, as
/// `scripts/release-pack.mjs`'s `TARGETS` names them
pub(crate) const PLATFORMS: [(&str, &str); 7] = [
    ("aarch64-apple-darwin", "darwin-arm64"),
    ("x86_64-apple-darwin", "darwin-x64"),
    ("x86_64-unknown-linux-gnu", "linux-x64-gnu"),
    ("aarch64-unknown-linux-gnu", "linux-arm64-gnu"),
    ("x86_64-unknown-linux-musl", "linux-x64-musl"),
    ("aarch64-unknown-linux-musl", "linux-arm64-musl"),
    ("x86_64-pc-windows-msvc", "win32-x64-msvc"),
];

/// What of the binding's `optionalDependencies` doesn't name each of its `napi.targets`' platform package, and only
/// those, at exactly `version`. The platform packages are named in elmdb's own npm scope (`napi.packageName`), where
/// only its owner can publish: an unscoped name not yet on the registry anyone could publish, and an install of elmdb
/// would fetch that stranger's package as its optional dependency and load its binary
pub(crate) fn platform_package_mismatches(version: &str, binding: &serde_json::Value) -> Vec<String> {
    let mut problems = Vec::new();
    let mut expected = Vec::new();
    let prefix = binding["napi"]["packageName"].as_str().filter(|name| name.starts_with("@elmdb/"));
    let Some(prefix) = prefix else {
        return vec![format!(
            "crates/elmdb-node/package.json's `napi.packageName` is {}, and is to name a package in the `@elmdb` scope",
            binding["napi"]["packageName"]
        )];
    };
    for target in binding["napi"]["targets"].as_array().into_iter().flatten() {
        match PLATFORMS.iter().find(|(triple, _)| target.as_str() == Some(triple)) {
            Some((_, platform)) => expected.push(format!("{prefix}-{platform}")),
            None => problems.push(format!(
                "crates/elmdb-node/package.json's `napi.targets` names {target}, which has no platform package"
            )),
        }
    }
    let named = binding["optionalDependencies"].as_object();
    for name in &expected {
        let held = named.and_then(|named| named.get(name)).unwrap_or(&serde_json::Value::Null);
        if held.as_str() != Some(version) {
            problems.push(format!(
                "crates/elmdb-node/package.json's `optionalDependencies.{name}` is {held}, and is to be \"{version}\""
            ));
        }
    }
    for name in named.into_iter().flat_map(|named| named.keys()) {
        if !expected.contains(name) {
            problems.push(format!(
                "crates/elmdb-node/package.json's `optionalDependencies.{name}` is the package of no target in `napi.targets`"
            ));
        }
    }
    problems
}

/// Checks that `crates/elmdb-node/package.json`'s `napi.targets` matches `deny.toml`'s `[graph].targets` and
/// `.github/workflows/release.yml`'s `build` matrix, `SBOMs` loop and `smoke` matrix
pub(crate) fn target_parity_mismatches(binding: &serde_json::Value, deny_toml: &str, release_yml: &str) -> Vec<String> {
    use std::collections::BTreeSet;
    let mut problems = Vec::new();
    let expected_targets: BTreeSet<String> = binding["napi"]["targets"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|t| t.as_str().map(str::to_owned))
        .collect();
    if expected_targets.is_empty() {
        return vec!["crates/elmdb-node/package.json's `napi.targets` holds no targets".to_owned()];
    }
    let expected_pairs: BTreeSet<(String, String)> = expected_targets
        .iter()
        .filter_map(|triple| {
            PLATFORMS.iter().find(|(t, _)| *t == triple).map(|(_, platform)| (triple.clone(), (*platform).to_owned()))
        })
        .collect();
    let expected_platforms: BTreeSet<String> = expected_pairs.iter().map(|(_, p)| p.clone()).collect();

    // 1. deny.toml [graph].targets
    let deny_targets = parse_deny_targets(deny_toml);
    if deny_targets.is_empty() {
        problems.push("deny.toml's [graph].targets holds no targets this could read".to_owned());
    } else {
        for target in expected_targets.difference(&deny_targets) {
            problems.push(format!("deny.toml's [graph].targets is missing {target:?} from `napi.targets`"));
        }
        for target in deny_targets.difference(&expected_targets) {
            problems.push(format!("deny.toml's [graph].targets names {target:?}, which is not in `napi.targets`"));
        }
    }

    // 2. .github/workflows/release.yml build matrix
    let build_pairs = parse_release_build_matrix(release_yml);
    if build_pairs.is_empty() {
        problems.push(".github/workflows/release.yml's `build` matrix holds no targets this could read".to_owned());
    } else {
        for (target, platform) in expected_pairs.difference(&build_pairs) {
            problems.push(format!(
                ".github/workflows/release.yml's `build` matrix is missing ({target}, {platform}) from `napi.targets`"
            ));
        }
        for (target, platform) in build_pairs.difference(&expected_pairs) {
            problems.push(format!(
                ".github/workflows/release.yml's `build` matrix names ({target}, {platform}), which is not in \
                 `napi.targets`"
            ));
        }
    }

    // 3. .github/workflows/release.yml SBOMs step
    let sbom_pairs = parse_release_sboms(release_yml);
    if sbom_pairs.is_empty() {
        problems.push(".github/workflows/release.yml's `SBOMs` step holds no target pairs this could read".to_owned());
    } else {
        for (target, platform) in expected_pairs.difference(&sbom_pairs) {
            problems.push(format!(
                ".github/workflows/release.yml's `SBOMs` step is missing {target}:{platform} from `napi.targets`"
            ));
        }
        for (target, platform) in sbom_pairs.difference(&expected_pairs) {
            problems.push(format!(
                ".github/workflows/release.yml's `SBOMs` step names {target}:{platform}, which is not in `napi.targets`"
            ));
        }
    }

    // 4. .github/workflows/release.yml smoke matrix
    let smoke_platforms = parse_release_smoke_matrix(release_yml);
    if smoke_platforms.is_empty() {
        problems.push(".github/workflows/release.yml's `smoke` matrix holds no platforms this could read".to_owned());
    } else {
        for platform in expected_platforms.difference(&smoke_platforms) {
            problems.push(format!(
                ".github/workflows/release.yml's `smoke` matrix is missing platform {platform:?} from `napi.targets`"
            ));
        }
        for platform in smoke_platforms.difference(&expected_platforms) {
            problems.push(format!(
                ".github/workflows/release.yml's `smoke` matrix names platform {platform:?}, which is not in \
                 `napi.targets`"
            ));
        }
    }

    problems
}

/// Parses `targets = [ ... ]` from `deny.toml`'s `[graph]` table
pub(crate) fn parse_deny_targets(deny_toml: &str) -> std::collections::BTreeSet<String> {
    let quoted = regex::Regex::new(r#""([^"]+)""#).expect("valid regex");
    let mut targets = std::collections::BTreeSet::new();
    let mut in_list = false;
    for raw in table(deny_toml, "[graph]") {
        let line = raw.split('#').next().unwrap_or("").trim();
        if !in_list {
            if let Some(rest) = line.strip_prefix("targets")
                && let Some(after_eq) = rest.trim_start().strip_prefix('=')
                && let Some(after_bracket) = after_eq.trim_start().strip_prefix('[')
            {
                in_list = true;
                for cap in quoted.captures_iter(after_bracket) {
                    targets.insert(cap[1].to_owned());
                }
                if after_bracket.contains(']') {
                    break;
                }
            }
        } else {
            for cap in quoted.captures_iter(line) {
                targets.insert(cap[1].to_owned());
            }
            if line.contains(']') {
                break;
            }
        }
    }
    targets
}

/// Returns the lines of one top-level job under `jobs:` in a GitHub Actions workflow file
pub(crate) fn workflow_job_lines<'a>(workflow: &'a str, job: &str) -> Vec<&'a str> {
    let header = format!("  {job}:");
    let mut lines = workflow.lines().skip_while(|line| line.trim_end() != header);
    if lines.next().is_none() {
        return Vec::new();
    }
    lines
        .take_while(|line| {
            // Next top-level job starts at 2-space indent with a key (not a comment or blank line)
            let is_next_job = line.starts_with("  ")
                && !line.starts_with("   ")
                && !line.trim_start().starts_with('#')
                && !line.trim().is_empty();
            let is_top_level = !line.starts_with(' ') && !line.trim_start().starts_with('#') && !line.trim().is_empty();
            !is_next_job && !is_top_level
        })
        .collect()
}

/// Extracts `(target, platform)` pairs from `.github/workflows/release.yml`'s `build` matrix
pub(crate) fn parse_release_build_matrix(release_yml: &str) -> std::collections::BTreeSet<(String, String)> {
    let target_re = regex::Regex::new(r"\btarget:\s*([A-Za-z0-9_-]+)").expect("valid regex");
    let platform_re = regex::Regex::new(r"\bplatform:\s*([A-Za-z0-9_-]+)").expect("valid regex");
    let mut pairs = std::collections::BTreeSet::new();
    let mut in_include = false;
    for line in workflow_job_lines(release_yml, "build") {
        let code = line.split('#').next().unwrap_or("");
        let trimmed = code.trim();
        if trimmed == "include:" {
            in_include = true;
            continue;
        }
        if in_include {
            if trimmed.is_empty() {
                continue;
            }
            if !trimmed.starts_with('-') {
                break;
            }
            if let (Some(t), Some(p)) = (target_re.captures(trimmed), platform_re.captures(trimmed)) {
                pairs.insert((t[1].to_owned(), p[1].to_owned()));
            }
        }
    }
    pairs
}

/// Extracts `(target, platform)` pairs from `.github/workflows/release.yml`'s `pack` job `SBOMs` step
pub(crate) fn parse_release_sboms(release_yml: &str) -> std::collections::BTreeSet<(String, String)> {
    let pair_re = regex::Regex::new(r"\b([a-z0-9_]+-[a-z0-9_-]+):([a-z0-9_-]+)\b").expect("valid regex");
    let mut pairs = std::collections::BTreeSet::new();
    let mut in_sboms = false;
    let mut in_for = false;
    for line in workflow_job_lines(release_yml, "pack") {
        let trimmed = line.trim();
        if trimmed == "- name: SBOMs" {
            in_sboms = true;
            continue;
        }
        if in_sboms {
            if trimmed.starts_with("- name:") || trimmed.starts_with("- uses:") {
                break;
            }
            if trimmed.starts_with("for pair in ") {
                in_for = true;
            }
            if in_for {
                for cap in pair_re.captures_iter(trimmed) {
                    pairs.insert((cap[1].to_owned(), cap[2].to_owned()));
                }
                if trimmed.contains("; do") {
                    break;
                }
            }
        }
    }
    pairs
}

/// Extracts `platform` names from `.github/workflows/release.yml`'s `smoke` matrix
pub(crate) fn parse_release_smoke_matrix(release_yml: &str) -> std::collections::BTreeSet<String> {
    let platform_re = regex::Regex::new(r"\bplatform:\s*([A-Za-z0-9_-]+)").expect("valid regex");
    let mut platforms = std::collections::BTreeSet::new();
    let mut in_include = false;
    for line in workflow_job_lines(release_yml, "smoke") {
        let code = line.split('#').next().unwrap_or("");
        let trimmed = code.trim();
        if trimmed == "include:" {
            in_include = true;
            continue;
        }
        if in_include {
            if trimmed.is_empty() {
                continue;
            }
            if !trimmed.starts_with('-') {
                break;
            }
            if let Some(p) = platform_re.captures(trimmed) {
                platforms.insert(p[1].to_owned());
            }
        }
    }
    platforms
}

/// Fails if any LMDB crate remains in the dependency tree (elmdb runs solely on Hardwood).
pub(crate) fn check_no_lmdb(root: &Path) -> Result<(), String> {
    let tree = dependency_tree(root)?;
    let found = lmdb_crates(&tree);
    if found.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "elmdb runs on Hardwood alone, but the dependency tree still holds {} LMDB crate(s):\n  {}",
            found.len(),
            found.join("\n  ")
        ))
    }
}

/// The crates besides ICU's whose output an index stores or whose exact determinism is part of the
/// storage/query contract: charabia's tokens (plus charabia's normalization,
/// language detection, and segmentation), plus `leiden-rs` and `libm`.
pub(crate) const INDEXED: [&str; 6] =
    ["charabia", "finl_unicode", "leiden-rs", "libm", "unicode-normalization", "whatlang"];

/// Every ICU crate the lockfile holds, and each of `INDEXED`, required by the workspace at exactly its locked version
/// and named among `elmdb`'s dependencies. A sort key is the collator's output: one stored under the stamp of these
/// versions (`crates/elmdb-projections/src/order.rs`) is read as this collator's, so a build that resolved another version of any of them
/// would read stale keys with no error; an index holds the others' output the same way. Required exactly, a consumer
/// of the crate resolves these or fails to resolve
pub(crate) fn check_exact(root: &Path) -> Result<(), String> {
    let read = |path: &str| std::fs::read_to_string(root.join(path)).map_err(|e| format!("{path}: {e}"));
    let (lock, workspace, elmdb) = (read("Cargo.lock")?, read("Cargo.toml")?, read("crates/elmdb/Cargo.toml")?);
    let mut problems = Vec::new();
    let mut indexed_found = Vec::new();
    let mut lines = lock.lines();
    while let Some(line) = lines.next() {
        let Some(name) = line.strip_prefix("name = \"").and_then(|rest| rest.strip_suffix('"')) else { continue };
        if INDEXED.contains(&name) {
            indexed_found.push(name);
        } else if !name.starts_with("icu_") {
            continue;
        }
        let version = lines.next().and_then(|line| line.strip_prefix("version = \"")).unwrap_or_default();
        let version = version.trim_end_matches('"');
        // From the registry, where a version is one thing: a path or a git source under the version is another crate
        if !lines.next().is_some_and(|line| line.starts_with("source = \"registry+")) {
            problems.push(format!("Cargo.lock doesn't take {name} from the registry"));
        }
        // Each in the table a build of the crate reads: one under a table of development or a target's
        // dependencies would hold no one who depends on elmdb
        let required =
            table(&workspace, "[workspace.dependencies]").find(|line| line.starts_with(&format!("{name} = ")));
        if !required.is_some_and(|line| line.contains(&format!("\"={version}\""))) {
            problems.push(format!("Cargo.toml's [workspace.dependencies] doesn't require {name} at exactly {version}"));
        }
        if !table(&elmdb, "[dependencies]").any(|line| line.trim() == format!("{name}.workspace = true")) {
            problems.push(format!("crates/elmdb/Cargo.toml's [dependencies] doesn't name {name}"));
        }
    }
    // The stamp takes the version of the data from the data itself, but the collator's crate has none to take
    problems.extend(stale_collator_stamp(&lock, &read("crates/elmdb-projections/src/order.rs")?));
    // A name here that the lockfile no longer holds would be checked by nothing
    for name in INDEXED {
        if !indexed_found.contains(&name) {
            problems.push(format!("Cargo.lock holds no {name}, which INDEXED names"));
        }
    }
    match problems.is_empty() {
        true => Ok(()),
        false => Err(format!(
            "A crate the collator is built from, or whose output an index stores, isn't required exactly, so a \
             build may resolve another and read what is stored as its own:\n  {}",
            problems.join("\n  ")
        )),
    }
}

/// The problem with `order`, the source of the order indexes, if its stamp is not of the collator that `lock` holds
pub(crate) fn stale_collator_stamp(lock: &str, order: &str) -> Option<String> {
    let version =
        lock.split_once("\nname = \"icu_collator\"\nversion = \"").and_then(|(_, rest)| rest.split('"').next());
    let version = version.unwrap_or("which Cargo.lock lacks");
    (!order.contains(&format!("\"icu_collator-{version}-cldr-\"")))
        .then(|| format!("ICU_COLLATOR_STAMP_VERSION doesn't name icu_collator {version}"))
}

/// Real production target triples checked by target-aware `cargo tree` gates (avoiding `--target all`
/// falsely activating `[target.'cfg(loom|shuttle)'.dependencies]`).
pub(crate) const TREE_TARGETS: [&str; 3] =
    ["x86_64-unknown-linux-gnu", "aarch64-apple-darwin", "x86_64-pc-windows-msvc"];

/// The workspace's crates at their default features across Linux, macOS, and Windows targets,
/// one `<name> v<version>` a line; development dependencies are left out, being in no build a user gets.
pub(crate) fn dependency_tree(root: &Path) -> Result<String, String> {
    let mut combined = String::new();
    for target in TREE_TARGETS {
        let output = Command::new(env!("CARGO"))
            .args([
                "tree",
                "--workspace",
                "--target",
                target,
                "--edges",
                "normal,build",
                "--prefix",
                "none",
                "--format",
                "{p}",
            ])
            .current_dir(root)
            .output()
            .map_err(|e| format!("cargo tree didn't run: {e}"))?;
        if !output.status.success() {
            return Err(format!("cargo tree --target {target} failed:\n{}", String::from_utf8_lossy(&output.stderr)));
        }
        combined.push_str(&String::from_utf8_lossy(&output.stdout));
        combined.push('\n');
    }
    Ok(combined)
}

/// Diagnostics are off by default (`crates/elmdb/src/diagnostics.rs`): without the `diagnostics` feature,
/// no crate in the default workspace dependency tree (across all targets) pulls in `tracing` or `tracing-core`.
pub(crate) fn check_diagnostics_off(root: &Path) -> Result<(), String> {
    let tree = dependency_tree(root)?;
    if !tree.lines().any(|line| line.starts_with("elmdb ")) {
        return Err(format!("cargo tree listed no elmdb, so check-diagnostics-off checked nothing:\n{tree}"));
    }
    if tree.lines().any(|line| line.starts_with("tracing ") || line.starts_with("tracing-core ")) {
        return Err(
            "A default workspace build pulls in `tracing` / `tracing-core`, which only the optional `diagnostics` feature may enable"
                .to_owned(),
        );
    }
    Ok(())
}

/// Failpoints are off by default (`crates/elmdb-storage/src/failpoints.rs`): neither default workspace builds nor
/// `elmdb-node` (npm/release) builds may enable `failpoints` via feature unification.
pub(crate) fn check_failpoints_off(root: &Path) -> Result<(), String> {
    for scope in [&["--workspace"][..], &["-p", "elmdb-node"][..]] {
        let output = Command::new(env!("CARGO"))
            .arg("tree")
            .args(scope)
            .args([
                "--target",
                "all",
                "--no-dedupe",
                "--edges",
                "normal,build",
                "--prefix",
                "none",
                "--format",
                "{p}|{f}",
            ])
            .current_dir(root)
            .output()
            .map_err(|e| format!("cargo tree didn't run: {e}"))?;
        if !output.status.success() {
            return Err(format!("cargo tree failed:\n{}", String::from_utf8_lossy(&output.stderr)));
        }
        let tree = String::from_utf8_lossy(&output.stdout);
        verify_no_failpoints_in_tree(&tree)?;
    }
    Ok(())
}

pub(crate) fn verify_no_failpoints_in_tree(tree: &str) -> Result<(), String> {
    let mut saw_storage = false;
    let mut violations = Vec::new();
    for line in tree.lines() {
        let Some((pkg_part, feats_part)) = line.split_once('|') else { continue };
        let Some(pkg) = pkg_part.split_whitespace().next() else { continue };
        if pkg == "elmdb-storage" {
            saw_storage = true;
        }
        let cleaned_feats = feats_part.trim().strip_suffix(" (*)").unwrap_or(feats_part.trim());
        if matches!(pkg, "elmdb-storage" | "elmdb-sim" | "elmdb")
            && cleaned_feats.split(',').map(str::trim).any(|f| f == "failpoints")
        {
            violations.push(format!("{pkg} ({cleaned_feats})"));
        }
    }
    if !saw_storage {
        return Err(format!("cargo tree listed no elmdb-storage, so check-failpoints-off checked nothing:\n{tree}"));
    }
    if violations.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "default build enabled `failpoints` via feature unification: {violations:?}; failpoints must remain opt-in"
        ))
    }
}

/// `op-counts` instrumentation is off by default (`crates/elmdb-hardwood/src/op_counts.rs`):
/// neither default workspace builds nor `elmdb-node` (npm/release) builds may enable `op-counts`.
pub(crate) fn check_op_counts_off(root: &Path) -> Result<(), String> {
    for scope in [&["--workspace"][..], &["-p", "elmdb-node"][..]] {
        let output = Command::new(env!("CARGO"))
            .arg("tree")
            .args(scope)
            .args([
                "--target",
                "all",
                "--no-dedupe",
                "--edges",
                "normal,build",
                "--prefix",
                "none",
                "--format",
                "{p}|{f}",
            ])
            .current_dir(root)
            .output()
            .map_err(|e| format!("cargo tree didn't run: {e}"))?;
        if !output.status.success() {
            return Err(format!("cargo tree failed:\n{}", String::from_utf8_lossy(&output.stderr)));
        }
        let tree = String::from_utf8_lossy(&output.stdout);
        verify_no_op_counts_in_tree(&tree)?;
    }
    Ok(())
}

pub(crate) fn verify_no_op_counts_in_tree(tree: &str) -> Result<(), String> {
    let mut saw_hardwood = false;
    let mut violations = Vec::new();
    for line in tree.lines() {
        let Some((pkg_part, feats_part)) = line.split_once('|') else { continue };
        let Some(pkg) = pkg_part.split_whitespace().next() else { continue };
        if pkg == "elmdb-hardwood" {
            saw_hardwood = true;
        }
        let cleaned_feats = feats_part.trim().strip_suffix(" (*)").unwrap_or(feats_part.trim());
        if matches!(pkg, "elmdb-hardwood" | "elmdb")
            && cleaned_feats.split(',').map(str::trim).any(|f| f == "op-counts")
        {
            violations.push(format!("{pkg} ({cleaned_feats})"));
        }
    }
    if !saw_hardwood {
        return Err(format!("cargo tree listed no elmdb-hardwood, so check-op-counts-off checked nothing:\n{tree}"));
    }
    if violations.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "default build enabled `op-counts` via feature unification: {violations:?}; op-counts must remain opt-in"
        ))
    }
}

pub(crate) fn check_leiden_serial(root: &Path) -> Result<(), String> {
    for target in TREE_TARGETS {
        let output = Command::new(env!("CARGO"))
            .args([
                "tree",
                "--workspace",
                "--target",
                target,
                "--edges",
                "features",
                "--invert",
                "leiden-rs",
                "--depth",
                "0",
            ])
            .args(["--prefix", "none", "--format", "{p}|{f}"])
            .current_dir(root)
            .output()
            .map_err(|e| format!("cargo tree didn't run: {e}"))?;
        if !output.status.success() {
            return Err(format!("cargo tree --target {target} failed:\n{}", String::from_utf8_lossy(&output.stderr)));
        }
        let tree = String::from_utf8_lossy(&output.stdout);
        let Some(features) = tree.lines().find_map(|line| line.strip_prefix("leiden-rs ")) else {
            return Err(format!("cargo tree --target {target} listed no leiden-rs, so this checked nothing:\n{tree}"));
        };
        match features.split_once('|').map(|(_, f)| f.trim()) {
            Some("") => {}
            enabled => {
                return Err(format!(
                    "The workspace builds leiden-rs on {target} with features {enabled:?}; communities need it with \
                     none, its rayon feature making a partition depend on thread timing"
                ));
            }
        }
    }
    Ok(())
}

/// Verifies every fuzz harness in `fuzz/` compiles cleanly with `--locked` so fuzz targets never bit-rot.
pub(crate) fn check_fuzz_compile(root: &Path) -> Result<(), String> {
    let manifest = root.join("fuzz/Cargo.toml");
    if !manifest.exists() {
        return Err(format!("missing fuzz manifest: {}", manifest.display()));
    }
    let status = Command::new(env!("CARGO"))
        .args(["check", "--locked", "--manifest-path"])
        .arg(&manifest)
        .arg("--bins")
        .current_dir(root)
        .status()
        .map_err(|e| format!("failed to run cargo check on fuzz/: {e}"))?;
    if !status.success() {
        return Err(format!("cargo check --locked on fuzz/ failed with {status}"));
    }
    Ok(())
}

/// The names of `package`'s direct dependencies in a `cargo tree --prefix depth` listing of the workspace
#[cfg(test)]
pub(crate) fn direct_dependencies(tree: &str, package: &str) -> Vec<String> {
    let mut under = false;
    let mut found = Vec::new();
    for line in tree.lines() {
        if let Some(root) = line.strip_prefix('0') {
            under = root.split_whitespace().next() == Some(package);
        } else if under && let Some(child) = line.strip_prefix('1') {
            found.extend(child.split_whitespace().next().map(str::to_owned));
        }
    }
    found
}

/// The distinct `<name> v<version>` entries of a `cargo tree` listing whose crate is an LMDB crate
/// (any non-`elmdb*` crate containing `lmdb`, `elmdb-lmdb`, or `heed`).
pub(crate) fn lmdb_crates(tree: &str) -> Vec<String> {
    let mut found: Vec<String> = tree
        .lines()
        .filter_map(|line| {
            let mut words = line.split_whitespace();
            let name = words.next()?;
            let version = words.next()?;
            let is_lmdb =
                name == "elmdb-lmdb" || name == "heed" || (name.contains("lmdb") && !name.starts_with("elmdb"));
            is_lmdb.then(|| format!("{name} {version}"))
        })
        .collect();
    found.sort();
    found.dedup();
    found
}
