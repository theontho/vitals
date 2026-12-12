//! fuzz/Cargo.toml compiles bedside's source as its library and declares
//! the program's features itself (cargo cannot inherit them), on as in a
//! default build plus any it turns on for its own targets (`encrypt`).
//! This fails when the two lists drift apart: a feature added to
//! ../Cargo.toml and not to the fuzz crate leaves its code out of every
//! fuzz target without a word.
use std::collections::BTreeMap;
use std::path::Path;

/// The `[features]` table of a Cargo.toml: each name and its list, in the
/// one-line `name = ["a", "b"]` form both files use.
fn features(path: &Path) -> BTreeMap<String, Vec<String>> {
    let text = std::fs::read_to_string(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    let mut out = BTreeMap::new();
    let mut inside = false;
    for line in text.lines().map(str::trim) {
        if line.starts_with('[') {
            inside = line == "[features]";
            continue;
        }
        if !inside || line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (name, list) = line.split_once('=').unwrap_or_else(|| panic!("{}: not `name = [...]`: {line}", path.display()));
        let list = list.trim();
        let inner = list
            .strip_prefix('[')
            .and_then(|l| l.strip_suffix(']'))
            .unwrap_or_else(|| panic!("{}: keep each feature's list on one line: {line}", path.display()));
        let items = inner.split(',').map(|s| s.trim().trim_matches('"').to_string()).filter(|s| !s.is_empty()).collect();
        out.insert(name.trim().to_string(), items);
    }
    assert!(!out.is_empty(), "{}: no [features]", path.display());
    out
}

#[test]
fn fuzz_crate_features_match_the_program() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    // the published crate ships tests/ but not fuzz/ (and a rewritten
    // Cargo.toml): the check is the repository's
    if !root.join("fuzz/Cargo.toml").exists() {
        eprintln!("no fuzz/Cargo.toml (a packaged crate): nothing to compare");
        return;
    }
    let mut program = features(&root.join("Cargo.toml"));
    let mut fuzz = features(&root.join("fuzz/Cargo.toml"));
    let mut fuzz_on = fuzz.remove("default").unwrap_or_default();
    let program_on = program.remove("default").unwrap_or_default();
    // every default of the program is on in the fuzz build; more may be
    // (`encrypt`, for its targets), as long as the program has them
    let missing: Vec<&String> = program_on.iter().filter(|f| !fuzz_on.contains(f)).collect();
    assert!(missing.is_empty(), "fuzz/Cargo.toml's default features leave out {missing:?}, on by default in ../Cargo.toml");
    fuzz_on.retain(|f| !program.contains_key(f));
    assert!(fuzz_on.is_empty(), "fuzz/Cargo.toml turns on {fuzz_on:?}, which ../Cargo.toml does not have");
    assert_eq!(fuzz, program, "fuzz/Cargo.toml must declare each feature as ../Cargo.toml does");
}
