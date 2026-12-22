//! Enforces the workspace crate dependency DAG (`cargo xtask check-layers`).
//!
//! Queries `cargo metadata --no-deps --format-version 1` (Cargo's own manifest parser and
//! workspace-dependency resolver) so renamed `package = "..."` aliases, `[workspace.dependencies]`
//! renames, `[target.'...']` tables, dotted keys, inline tables, triple-quoted strings, and
//! deprecated `dev_dependencies`/`build_dependencies` tables can never bypass the check.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::process::Command;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LayerSpec {
    name: &'static str,
    layer: u8,
    allowed_deps: &'static [&'static str],
    allowed_dev_deps: &'static [&'static str],
}

/// Authoritative workspace crate layer topology.
///
/// Key architectural invariants enforced here (and self-checked by `validate_policy_invariants`):
/// - **Pure generic `KvStore` seam:** Layers 2–4 (`elmdb-engine`, `elmdb-projections`, `elmdb-vec`,
///   `elmdb-query`, `elmdb-invalidation`) NEVER depend on concrete backends (`elmdb-hardwood`,
///   `elmdb-sim`, `elmdb-os`) in `[dependencies]` or `[build-dependencies]` — only in `[dev-dependencies]`.
/// - **No inverted storage layer:** `elmdb-hardwood` NEVER depends on Layers 2–6 (even in `[dev-dependencies]`).
/// - **Facade discipline:** Layer 6 (`elmdb-node`, `elmdb-cli`, `xtask`) goes through `elmdb` (plus
///   `elmdb-wire` for `elmdb-node`) and NEVER reaches around the facade into internal crates, and no
///   crate may depend on any Layer 6 crate.
/// - **Strict DAG:** `[dependencies]` / `[build-dependencies]` may only target strictly lower layers
///   (plus the two explicit intra-layer directed edges `elmdb-vec -> elmdb-projections` and
///   `elmdb-invalidation -> elmdb-query`), and no crate may self-depend in any dependency section.
const CRATE_LAYERS: &[LayerSpec] = &[
    // Layer 0 — Leaf / Foundation (zero internal workspace deps)
    LayerSpec { name: "elmdb-storage", layer: 0, allowed_deps: &[], allowed_dev_deps: &[] },
    LayerSpec { name: "elmdb-os", layer: 0, allowed_deps: &[], allowed_dev_deps: &[] },
    // Layer 1 — Wire Codec & Storage Backends (Layer 0 only for normal deps)
    LayerSpec { name: "elmdb-wire", layer: 1, allowed_deps: &["elmdb-storage"], allowed_dev_deps: &[] },
    LayerSpec { name: "elmdb-sim", layer: 1, allowed_deps: &["elmdb-storage"], allowed_dev_deps: &[] },
    LayerSpec {
        name: "elmdb-hardwood",
        layer: 1,
        allowed_deps: &["elmdb-storage"],
        allowed_dev_deps: &["elmdb-sim", "elmdb-wire"],
    },
    // Layer 2 — Core Engine (generic over KvStore; backends allowed in dev-deps only)
    LayerSpec {
        name: "elmdb-engine",
        layer: 2,
        allowed_deps: &["elmdb-storage", "elmdb-wire"],
        allowed_dev_deps: &["elmdb-hardwood", "elmdb-sim"],
    },
    // Layer 3 — Projections & Vectors (`elmdb-vec -> elmdb-projections` intra-layer edge)
    LayerSpec {
        name: "elmdb-projections",
        layer: 3,
        allowed_deps: &["elmdb-engine", "elmdb-storage", "elmdb-wire"],
        allowed_dev_deps: &["elmdb-hardwood", "elmdb-sim"],
    },
    LayerSpec {
        name: "elmdb-vec",
        layer: 3,
        allowed_deps: &["elmdb-engine", "elmdb-projections", "elmdb-storage", "elmdb-wire"],
        allowed_dev_deps: &["elmdb-hardwood", "elmdb-sim"],
    },
    // Layer 4 — Query & Invalidation (`elmdb-invalidation -> elmdb-query` intra-layer edge)
    LayerSpec {
        name: "elmdb-query",
        layer: 4,
        allowed_deps: &["elmdb-engine", "elmdb-projections", "elmdb-storage", "elmdb-vec", "elmdb-wire"],
        allowed_dev_deps: &["elmdb-hardwood", "elmdb-sim"],
    },
    LayerSpec {
        name: "elmdb-invalidation",
        layer: 4,
        allowed_deps: &["elmdb-engine", "elmdb-projections", "elmdb-query", "elmdb-storage", "elmdb-wire"],
        allowed_dev_deps: &["elmdb-hardwood", "elmdb-sim", "elmdb-vec"],
    },
    // Layer 5 — Public Facade (composes Layers 0–4)
    LayerSpec {
        name: "elmdb",
        layer: 5,
        allowed_deps: &[
            "elmdb-engine",
            "elmdb-hardwood",
            "elmdb-invalidation",
            "elmdb-os",
            "elmdb-projections",
            "elmdb-query",
            "elmdb-storage",
            "elmdb-vec",
            "elmdb-wire",
        ],
        allowed_dev_deps: &["elmdb-sim"],
    },
    // Layer 6 — Bindings, CLI & Tooling (facade + wire only; no crate may depend on Layer 6)
    LayerSpec { name: "elmdb-node", layer: 6, allowed_deps: &["elmdb", "elmdb-wire"], allowed_dev_deps: &[] },
    LayerSpec { name: "elmdb-cli", layer: 6, allowed_deps: &["elmdb"], allowed_dev_deps: &[] },
    LayerSpec { name: "xtask", layer: 6, allowed_deps: &["elmdb"], allowed_dev_deps: &[] },
];

const CONCRETE_BACKENDS: &[&str] = &["elmdb-hardwood", "elmdb-sim", "elmdb-os"];

/// Validates that a `LayerSpec` policy table itself upholds all four documented architectural invariants.
fn validate_policy_invariants(specs: &[LayerSpec]) -> Result<(), String> {
    let by_name: BTreeMap<&str, LayerSpec> = specs.iter().map(|s| (s.name, *s)).collect();
    if by_name.len() != specs.len() {
        return Err("CRATE_LAYERS contains duplicate crate entries".to_owned());
    }
    for spec in specs {
        for &dep in spec.allowed_deps {
            if dep == spec.name {
                return Err(format!("CRATE_LAYERS: {} may not self-depend", spec.name));
            }
            let Some(target) = by_name.get(dep) else {
                return Err(format!("CRATE_LAYERS: {} lists unknown dep `{dep}`", spec.name));
            };
            if target.layer == 6 {
                return Err(format!("CRATE_LAYERS: {} may not depend on Layer 6 crate `{dep}`", spec.name));
            }
            let allowed_intra = (spec.name == "elmdb-vec" && dep == "elmdb-projections")
                || (spec.name == "elmdb-invalidation" && dep == "elmdb-query");
            if target.layer >= spec.layer && !allowed_intra {
                return Err(format!(
                    "CRATE_LAYERS: {} (L{}) normal dep `{dep}` (L{}) violates strict DAG",
                    spec.name, spec.layer, target.layer
                ));
            }
            if (2..=4).contains(&spec.layer) && CONCRETE_BACKENDS.contains(&dep) {
                return Err(format!(
                    "CRATE_LAYERS: middle crate {} (L{}) may not list concrete backend `{dep}` in allowed_deps",
                    spec.name, spec.layer
                ));
            }
            if spec.layer == 6 && !is_allowed_layer6_dep(spec.name, dep) {
                return Err(format!("CRATE_LAYERS: Layer 6 crate {} may not bypass facade with `{dep}`", spec.name));
            }
        }
        for &dep in spec.allowed_dev_deps {
            if dep == spec.name {
                return Err(format!("CRATE_LAYERS: {} may not self-dev-depend", spec.name));
            }
            let Some(target) = by_name.get(dep) else {
                return Err(format!("CRATE_LAYERS: {} lists unknown dev-dep `{dep}`", spec.name));
            };
            if target.layer == 6 {
                return Err(format!("CRATE_LAYERS: {} may not dev-depend on Layer 6 crate `{dep}`", spec.name));
            }
            if spec.name == "elmdb-hardwood" && target.layer >= 2 {
                return Err(format!(
                    "CRATE_LAYERS: elmdb-hardwood may not dev-depend on upper crate `{dep}` (L{})",
                    target.layer
                ));
            }
            if spec.layer == 6 && !is_allowed_layer6_dep(spec.name, dep) {
                return Err(format!(
                    "CRATE_LAYERS: Layer 6 crate {} may not bypass facade in dev-deps with `{dep}`",
                    spec.name
                ));
            }
        }
    }
    Ok(())
}

fn is_allowed_layer6_dep(crate_name: &str, dep: &str) -> bool {
    dep == "elmdb" || (crate_name == "elmdb-node" && dep == "elmdb-wire")
}

#[derive(Debug)]
struct MemberMetadata {
    name: String,
    manifest_rel: String,
    normal_deps: BTreeSet<String>,
    dev_deps: BTreeSet<String>,
}

fn load_workspace_metadata(root: &Path) -> Result<Vec<MemberMetadata>, String> {
    let manifest_path = root.join("Cargo.toml");
    let output = Command::new(env!("CARGO"))
        .args(["metadata", "--no-deps", "--format-version", "1", "--manifest-path"])
        .arg(&manifest_path)
        .current_dir(root)
        .output()
        .map_err(|e| format!("failed to run cargo metadata: {e}"))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(format!("cargo metadata failed for {}: {}", manifest_path.display(), stderr.trim()));
    }
    let meta: serde_json::Value =
        serde_json::from_slice(&output.stdout).map_err(|e| format!("invalid cargo metadata JSON: {e}"))?;
    let packages =
        meta["packages"].as_array().ok_or_else(|| "cargo metadata output missing `packages` array".to_owned())?;

    let mut members = Vec::with_capacity(packages.len());
    for pkg in packages {
        let name = pkg["name"].as_str().ok_or_else(|| "cargo metadata package missing `name`".to_owned())?.to_owned();
        let manifest_abs = pkg["manifest_path"]
            .as_str()
            .ok_or_else(|| format!("cargo metadata package `{name}` missing `manifest_path`"))?;
        let manifest_rel = Path::new(manifest_abs)
            .strip_prefix(root)
            .map(|p| p.display().to_string())
            .unwrap_or_else(|_| manifest_abs.to_owned());

        let mut normal_deps = BTreeSet::new();
        let mut dev_deps = BTreeSet::new();
        if let Some(deps) = pkg["dependencies"].as_array() {
            for dep in deps {
                let dep_name = dep["name"]
                    .as_str()
                    .ok_or_else(|| format!("cargo metadata dependency of `{name}` missing `name`"))?;
                match dep["kind"].as_str() {
                    None | Some("build") => {
                        normal_deps.insert(dep_name.to_owned());
                    }
                    Some("dev") => {
                        dev_deps.insert(dep_name.to_owned());
                    }
                    Some(other) => {
                        return Err(format!(
                            "cargo metadata reported unexpected dependency kind `{other}` for `{name}` -> `{dep_name}`"
                        ));
                    }
                }
            }
        }
        members.push(MemberMetadata { name, manifest_rel, normal_deps, dev_deps });
    }
    if members.is_empty() {
        return Err(format!("{}: no workspace members found", manifest_path.display()));
    }
    Ok(members)
}

/// Verifies every workspace member crate's internal dependencies against `CRATE_LAYERS`.
pub(crate) fn check_layers(root: &Path) -> Result<(), String> {
    check_layers_with_policy(root, CRATE_LAYERS)
}

fn check_layers_with_policy(root: &Path, specs: &[LayerSpec]) -> Result<(), String> {
    validate_policy_invariants(specs)?;
    let members = load_workspace_metadata(root)?;
    let policy: BTreeMap<&str, LayerSpec> = specs.iter().map(|s| (s.name, *s)).collect();
    let workspace_crates: BTreeSet<&str> = members.iter().map(|m| m.name.as_str()).collect();

    let mut violations = Vec::new();

    // 1. Every workspace member must declare its layer, and no stale layer entry may linger.
    for m in &members {
        if !policy.contains_key(m.name.as_str()) {
            violations.push(format!(
                "workspace member `{}` ({}) is missing from `CRATE_LAYERS` in xtask/src/layers.rs",
                m.name, m.manifest_rel
            ));
        }
    }
    for spec in specs {
        if !workspace_crates.contains(spec.name) {
            violations.push(format!("`CRATE_LAYERS` lists `{}` which is not a workspace member", spec.name));
        }
    }

    // 2. Check every internal workspace dependency of every member crate.
    for m in &members {
        let Some(spec) = policy.get(m.name.as_str()) else {
            continue;
        };
        let allowed_normal: BTreeSet<&str> = spec.allowed_deps.iter().copied().collect();
        let allowed_dev: BTreeSet<&str> =
            spec.allowed_deps.iter().chain(spec.allowed_dev_deps.iter()).copied().collect();

        for dep in m.normal_deps.iter().filter(|d| workspace_crates.contains(d.as_str())) {
            if !allowed_normal.contains(dep.as_str()) {
                let dep_layer = policy.get(dep.as_str()).map(|s| s.layer).unwrap_or(99);
                violations.push(format!(
                    "`{}` (L{}, {}) has forbidden [dependencies]/[build-dependencies] edge -> `{dep}` (L{}); allowed: {:?}",
                    m.name, spec.layer, m.manifest_rel, dep_layer, spec.allowed_deps
                ));
            }
        }
        for dep in m.dev_deps.iter().filter(|d| workspace_crates.contains(d.as_str())) {
            if !allowed_dev.contains(dep.as_str()) {
                let dep_layer = policy.get(dep.as_str()).map(|s| s.layer).unwrap_or(99);
                let allowed_dev_list: Vec<&str> = allowed_dev.iter().copied().collect();
                violations.push(format!(
                    "`{}` (L{}, {}) has forbidden [dev-dependencies] edge -> `{dep}` (L{}); allowed: {:?}",
                    m.name, spec.layer, m.manifest_rel, dep_layer, allowed_dev_list
                ));
            }
        }
    }

    if violations.is_empty() {
        Ok(())
    } else {
        Err(format!("workspace crate layer violation(s) found:\n  - {}", violations.join("\n  - ")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_minimal_valid_workspace(root: &Path, extra_root: &str) {
        let member_list = CRATE_LAYERS
            .iter()
            .map(|s| if s.name == "xtask" { "\"xtask\"".to_owned() } else { format!("\"crates/{}\"", s.name) })
            .collect::<Vec<_>>()
            .join(", ");
        std::fs::write(
            root.join("Cargo.toml"),
            format!("[workspace]\nresolver = \"2\"\nmembers = [{member_list}]\n{extra_root}"),
        )
        .unwrap();
        for spec in CRATE_LAYERS {
            let dir = if spec.name == "xtask" { root.join("xtask") } else { root.join("crates").join(spec.name) };
            std::fs::create_dir_all(dir.join("src")).unwrap();
            std::fs::write(dir.join("src/lib.rs"), "").unwrap();
            let rel_prefix = if spec.name == "xtask" { "../crates" } else { ".." };
            let mut body = format!(
                "[package]\nname = \"{}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[dependencies]\n",
                spec.name
            );
            for dep in spec.allowed_deps {
                body.push_str(&format!("{dep} = {{ path = \"{rel_prefix}/{dep}\" }}\n"));
            }
            body.push_str("\n[dev-dependencies]\n");
            for dep in spec.allowed_dev_deps {
                body.push_str(&format!("{dep} = {{ path = \"{rel_prefix}/{dep}\" }}\n"));
            }
            std::fs::write(dir.join("Cargo.toml"), body).unwrap();
        }
    }

    #[test]
    fn current_workspace_passes_layer_check() {
        check_layers(&crate::workspace_root()).unwrap();
    }

    #[test]
    fn policy_validator_rejects_every_architectural_invariant_violation() {
        validate_policy_invariants(CRATE_LAYERS).unwrap();

        // 1. Middle crate listing concrete backend in allowed_deps
        let mut bad = CRATE_LAYERS.to_vec();
        bad.iter_mut().find(|s| s.name == "elmdb-engine").unwrap().allowed_deps =
            &["elmdb-storage", "elmdb-wire", "elmdb-hardwood"];
        let err = validate_policy_invariants(&bad).unwrap_err();
        assert!(err.contains("concrete backend") && err.contains("elmdb-hardwood"), "{err}");

        // 2. Layer 6 facade bypass (normal dep and dev-dep)
        let mut bad = CRATE_LAYERS.to_vec();
        bad.iter_mut().find(|s| s.name == "elmdb-cli").unwrap().allowed_deps = &["elmdb", "elmdb-engine"];
        let err = validate_policy_invariants(&bad).unwrap_err();
        assert!(err.contains("bypass facade") && err.contains("elmdb-engine"), "{err}");

        let mut bad = CRATE_LAYERS.to_vec();
        bad.iter_mut().find(|s| s.name == "elmdb-cli").unwrap().allowed_dev_deps = &["elmdb-sim"];
        let err = validate_policy_invariants(&bad).unwrap_err();
        assert!(err.contains("bypass facade") && err.contains("elmdb-sim"), "{err}");

        // 3. Inverted storage layer: elmdb-hardwood dev-dep on upper crate
        let mut bad = CRATE_LAYERS.to_vec();
        bad.iter_mut().find(|s| s.name == "elmdb-hardwood").unwrap().allowed_dev_deps = &["elmdb-engine"];
        let err = validate_policy_invariants(&bad).unwrap_err();
        assert!(err.contains("elmdb-hardwood") && err.contains("upper crate"), "{err}");

        // 4. Reverse intra-layer edge (elmdb-projections -> elmdb-vec)
        let mut bad = CRATE_LAYERS.to_vec();
        bad.iter_mut().find(|s| s.name == "elmdb-projections").unwrap().allowed_deps = &["elmdb-engine", "elmdb-vec"];
        let err = validate_policy_invariants(&bad).unwrap_err();
        assert!(err.contains("strict DAG") && err.contains("elmdb-vec"), "{err}");

        // 5. Self-dependency in normal and dev deps
        let mut bad = CRATE_LAYERS.to_vec();
        bad.iter_mut().find(|s| s.name == "elmdb-storage").unwrap().allowed_deps = &["elmdb-storage"];
        let err = validate_policy_invariants(&bad).unwrap_err();
        assert!(err.contains("self-depend"), "{err}");

        let mut bad = CRATE_LAYERS.to_vec();
        bad.iter_mut().find(|s| s.name == "elmdb-storage").unwrap().allowed_dev_deps = &["elmdb-storage"];
        let err = validate_policy_invariants(&bad).unwrap_err();
        assert!(err.contains("self-dev-depend"), "{err}");

        // 6. Dependency on Layer 6 crate
        let mut bad = CRATE_LAYERS.to_vec();
        bad.iter_mut().find(|s| s.name == "elmdb").unwrap().allowed_dev_deps = &["elmdb-cli"];
        let err = validate_policy_invariants(&bad).unwrap_err();
        assert!(err.contains("Layer 6") && err.contains("elmdb-cli"), "{err}");
    }

    #[test]
    fn rejects_all_manifest_bypasses_and_allows_renamed_external_crate() {
        let dir = tempfile::tempdir().unwrap();
        let ws_deps =
            "\n[workspace.dependencies]\nhw_ws = { package = \"elmdb-hardwood\", path = \"crates/elmdb-hardwood\" }\n";
        write_minimal_valid_workspace(dir.path(), ws_deps);
        check_layers(dir.path()).unwrap();

        let eng = dir.path().join("crates/elmdb-engine/Cargo.toml");
        let eng_orig = std::fs::read_to_string(&eng).unwrap();

        // 1. Workspace-renamed dependency bypass: hw_ws.workspace = true -> elmdb-hardwood
        std::fs::write(&eng, eng_orig.replace("[dependencies]\n", "[dependencies]\nhw_ws.workspace = true\n")).unwrap();
        let err = check_layers(dir.path()).unwrap_err();
        assert!(err.contains("elmdb-engine") && err.contains("elmdb-hardwood"), "{err}");

        // 2. Quoted "package" inside target inline table
        std::fs::write(
            &eng,
            format!("{eng_orig}\n[target.'cfg(unix)']\ndependencies = {{ hw = {{ \"package\" = \"elmdb-hardwood\", path = \"../elmdb-hardwood\" }} }}\n"),
        )
        .unwrap();
        let err = check_layers(dir.path()).unwrap_err();
        assert!(err.contains("elmdb-engine") && err.contains("elmdb-hardwood"), "{err}");

        // 3. Root-table dotted dependency with triple-quoted package name
        let eng_no_deps = eng_orig.replacen("[dependencies]\n", "", 1);
        std::fs::write(
            &eng,
            format!("dependencies.hw.package = \"\"\"elmdb-hardwood\"\"\"\ndependencies.hw.path = \"../elmdb-hardwood\"\n{eng_no_deps}"),
        )
        .unwrap();
        let err = check_layers(dir.path()).unwrap_err();
        assert!(err.contains("elmdb-engine") && err.contains("elmdb-hardwood"), "{err}");

        // 4. [target] table with quoted cfg key + build-dependencies
        std::fs::write(
            &eng,
            format!("{eng_orig}\n[target]\n'cfg(target_os = \"linux\")'.build-dependencies.sim_alias = {{ package = \"elmdb-sim\", path = \"../elmdb-sim\" }}\n"),
        )
        .unwrap();
        let err = check_layers(dir.path()).unwrap_err();
        assert!(err.contains("elmdb-engine") && err.contains("elmdb-sim"), "{err}");

        // 5. No false positive when an external crate is aliased to a forbidden workspace crate name
        std::fs::write(
            &eng,
            eng_orig.replace(
                "[dependencies]\n",
                "[dependencies]\nelmdb-os.package = \"serde\"\nelmdb-os.version = \"1.0\"\n",
            ),
        )
        .unwrap();
        check_layers(dir.path()).unwrap();

        // 6. Inverted storage layer: deprecated snake_case [dev_dependencies] on elmdb-hardwood -> elmdb-engine
        std::fs::write(&eng, &eng_orig).unwrap();
        let hw = dir.path().join("crates/elmdb-hardwood/Cargo.toml");
        let hw_orig = std::fs::read_to_string(&hw).unwrap();
        std::fs::write(
            &hw,
            hw_orig
                .replace("[dev-dependencies]\n", "[dev_dependencies]\nelmdb-engine = { path = \"../elmdb-engine\" }\n"),
        )
        .unwrap();
        let err = check_layers(dir.path()).unwrap_err();
        assert!(err.contains("elmdb-hardwood") && err.contains("elmdb-engine"), "{err}");

        // 7. Layer 6 facade bypass: elmdb-cli -> elmdb-engine
        std::fs::write(&hw, &hw_orig).unwrap();
        let cli = dir.path().join("crates/elmdb-cli/Cargo.toml");
        let cli_orig = std::fs::read_to_string(&cli).unwrap();
        std::fs::write(
            &cli,
            cli_orig.replace("[dependencies]\n", "[dependencies]\nelmdb-engine.path = \"../elmdb-engine\"\n"),
        )
        .unwrap();
        let err = check_layers(dir.path()).unwrap_err();
        assert!(err.contains("elmdb-cli") && err.contains("elmdb-engine"), "{err}");

        // 8. Reverse intra-layer edge: elmdb-projections -> elmdb-vec
        std::fs::write(&cli, &cli_orig).unwrap();
        let proj = dir.path().join("crates/elmdb-projections/Cargo.toml");
        let proj_orig = std::fs::read_to_string(&proj).unwrap();
        std::fs::write(
            &proj,
            proj_orig.replace("[dependencies]\n", "[dependencies]\nelmdb-vec.path = \"../elmdb-vec\"\n"),
        )
        .unwrap();
        let err = check_layers(dir.path()).unwrap_err();
        assert!(err.contains("elmdb-projections") && err.contains("elmdb-vec"), "{err}");

        // 9. Undeclared workspace member
        std::fs::write(&proj, &proj_orig).unwrap();
        std::fs::create_dir_all(dir.path().join("crates/elmdb-mystery/src")).unwrap();
        std::fs::write(dir.path().join("crates/elmdb-mystery/src/lib.rs"), "").unwrap();
        std::fs::write(
            dir.path().join("crates/elmdb-mystery/Cargo.toml"),
            "[package]\nname = \"elmdb-mystery\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        )
        .unwrap();
        let root_toml = std::fs::read_to_string(dir.path().join("Cargo.toml")).unwrap();
        let updated = root_toml.replacen("\"xtask\"]", "\"xtask\", \"crates/elmdb-mystery\"]", 1);
        std::fs::write(dir.path().join("Cargo.toml"), updated).unwrap();
        let err = check_layers(dir.path()).unwrap_err();
        assert!(err.contains("elmdb-mystery") && err.contains("CRATE_LAYERS"), "{err}");

        // 10. Stale CRATE_LAYERS entry
        let mut with_stale = CRATE_LAYERS.to_vec();
        with_stale.push(LayerSpec { name: "elmdb-ghost", layer: 0, allowed_deps: &[], allowed_dev_deps: &[] });
        let err = check_layers_with_policy(&crate::workspace_root(), &with_stale).unwrap_err();
        assert!(err.contains("elmdb-ghost") && err.contains("not a workspace member"), "{err}");
    }
}
