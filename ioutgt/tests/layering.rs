//! Module layering, formerly enforced by crate boundaries.

use std::path::{Path, PathBuf};

const SIBLINGS: &[&str] = &[
    "engine", "uring", "cpus", "stream", "queue", "backend", "control", "harness", "rdma",
];

/// The path roots that reach a sibling module from anywhere in a module:
/// absolute (`crate::`), through the self dev-dependency (`ioutgt::`, usable
/// in unit tests), and relative from a module's direct child
/// (`super::super::`). A module's own `mod.rs` also reaches the crate root
/// with a single `super::`; [`mod_rs_super_hits`] covers that.
const ROOTS: &[&str] = &["crate", "ioutgt", "super::super"];

/// Sibling modules outside `ok` that `mod.rs` text of `module` reaches with
/// a single `super::` (the crate root there): `super::<sibling>` and the
/// members of a `super::{…}` group, which may span lines. Inside a nested
/// `mod tests`, `super::` is the module itself, so a child item named like
/// a forbidden sibling would be reported too: rename it.
fn mod_rs_super_hits(module: &str, ok: &[&str], lines: &[String]) -> Vec<(usize, &'static str)> {
    let mut hits = Vec::new();
    let mut group_from = None;
    for (i, code) in lines.iter().enumerate() {
        for &sibling in SIBLINGS {
            if sibling == module || ok.contains(&sibling) {
                continue;
            }
            // `super::super::x` is ROOTS' business, not a single `super::`.
            let direct = code
                .match_indices(&format!("super::{sibling}"))
                .any(|(at, m)| {
                    !code[..at].ends_with("super::")
                        && !code[..at].chars().next_back().is_some_and(is_ident)
                        && !code[at + m.len()..].chars().next().is_some_and(is_ident)
                });
            let grouped = group_from.is_some() || code.contains("super::{");
            let member = grouped && {
                let tail = match code.find("super::{") {
                    Some(at) if group_from.is_none() => &code[at..],
                    _ => code.as_str(),
                };
                let tail = tail.split('}').next().unwrap();
                !after_word(tail, sibling).is_empty()
            };
            if direct || member {
                hits.push((i + 1, sibling));
            }
        }
        if code.contains("super::{") && !code[code.find("super::{").unwrap()..].contains('}') {
            group_from = Some(i);
        } else if group_from.is_some() && code.contains('}') {
            group_from = None;
        }
    }
    hits
}

fn allowed(module: &str) -> &'static [&'static str] {
    match module {
        "engine" | "uring" | "cpus" => &[],
        "stream" | "queue" | "backend" => &["engine", "uring"],
        "control" => &["engine", "backend", "cpus"],
        "harness" => &["engine", "uring", "cpus", "control"],
        "rdma" => &["engine", "uring"],
        other => panic!("unclassified module {other}: add it to tests/layering.rs"),
    }
}

fn root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

fn src() -> PathBuf {
    root().join("src")
}

/// The module directories under `src/`, sorted. `src/` holds only `lib.rs`
/// besides them: a single-file module would escape both the classification
/// and the scan.
fn modules() -> Vec<String> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(src()).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_str().unwrap().to_owned();
        if path.is_dir() {
            out.push(name);
        } else {
            assert_eq!(
                name, "lib.rs",
                "src/{name}: a module lives in its own directory (src/<module>/mod.rs) \
                 so tests/layering.rs classifies and scans it"
            );
        }
    }
    out.sort();
    out
}

/// `text` as the scan reads it, one entry per line: comments (`//` tails,
/// doc comments, `/* */` blocks) dropped and string and char literal
/// contents blanked, so prose naming a path does not count.
fn code_of(text: &str) -> Vec<String> {
    let mut lines = vec![String::new()];
    let mut chars = text.chars().peekable();
    let (mut in_str, mut in_block, mut in_line) = (false, false, false);
    while let Some(c) = chars.next() {
        if c == '\n' {
            lines.push(String::new());
            in_line = false;
            continue;
        }
        let line = lines.last_mut().unwrap();
        if in_line {
            continue;
        }
        if in_block {
            if c == '*' && chars.peek() == Some(&'/') {
                chars.next();
                in_block = false;
            }
            continue;
        }
        if in_str {
            match c {
                '\\' => {
                    // An escaped `"` or `\` must not end or extend the literal.
                    chars.next_if(|&n| n != '\n');
                }
                '"' => {
                    in_str = false;
                    line.push('"');
                }
                _ => {}
            }
            continue;
        }
        match c {
            '"' => {
                in_str = true;
                line.push('"');
            }
            '/' if chars.peek() == Some(&'/') => in_line = true,
            '/' if chars.peek() == Some(&'*') => {
                chars.next();
                in_block = true;
            }
            '\'' => {
                // A char literal (`'"'`, `'\''`) is skipped whole; a lifetime
                // or label (`'a`) is kept.
                let mut ahead = chars.clone();
                match (ahead.next(), ahead.next()) {
                    (Some('\\'), _) => {
                        chars.next();
                        chars.next();
                        while chars.next_if(|&n| n != '\'' && n != '\n').is_some() {}
                        chars.next_if_eq(&'\'');
                        line.push_str("' '");
                    }
                    (Some(_), Some('\'')) => {
                        chars.next();
                        chars.next();
                        line.push_str("' '");
                    }
                    _ => line.push(c),
                }
            }
            _ => line.push(c),
        }
    }
    lines
}

/// Every line of every `*.rs` file under `dir` (recursively) as
/// `(path, 1-based line number, code)`, the code as [`code_of`] reads it.
fn code_lines(dir: &Path) -> Vec<(String, usize, String)> {
    let mut files = Vec::new();
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(d) = dirs.pop() {
        for entry in std::fs::read_dir(&d).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                files.push(path);
            }
        }
    }
    files.sort();
    let mut out = Vec::new();
    for path in files {
        let text = std::fs::read_to_string(&path).unwrap();
        let shown = path.strip_prefix(root()).unwrap().display().to_string();
        for (n, code) in code_of(&text).into_iter().enumerate() {
            out.push((shown.clone(), n + 1, code));
        }
    }
    out
}

/// The crate's dependencies as code names them (`io-uring` → `io_uring`):
/// the keys of `[dependencies]`, `[dev-dependencies]` and
/// `[build-dependencies]` in `Cargo.toml` (or their `[<table>.<name>]`
/// form), minus the self dev-dependency. Read at test time, so a dependency
/// added later is covered without editing this test.
fn dependencies() -> Vec<String> {
    const TABLES: &[&str] = &["dependencies", "dev-dependencies", "build-dependencies"];
    let manifest = std::fs::read_to_string(root().join("Cargo.toml")).unwrap();
    let mut names = Vec::new();
    let mut in_table = false;
    for line in manifest.lines() {
        let line = line.split('#').next().unwrap().trim();
        if let Some(table) = line.strip_prefix('[') {
            let table = table.trim_end_matches(']').trim();
            in_table = TABLES.contains(&table);
            for &t in TABLES {
                if let Some(name) = table.strip_prefix(t).and_then(|n| n.strip_prefix('.')) {
                    names.push(name.to_owned());
                }
            }
        } else if in_table && let Some((key, _)) = line.split_once('=') {
            names.push(key.to_owned());
        }
    }
    let mut out: Vec<String> = names
        .iter()
        .map(|n| n.trim().trim_matches('"').replace('-', "_"))
        .filter(|n| n != "ioutgt")
        .collect();
    out.sort();
    out.dedup();
    assert!(!out.is_empty(), "no dependencies parsed from Cargo.toml");
    out
}

fn is_ident(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

/// What follows each whole-word occurrence of `word` in `code`: `crate::uring`
/// occurs in `crate::uring::ops` but not in `crate::uring_x`, `tokio` in
/// `tokio::spawn` but not in `my_tokio::spawn`.
fn after_word<'a>(code: &'a str, word: &str) -> Vec<&'a str> {
    code.match_indices(word)
        .filter(|&(i, _)| !code[..i].chars().next_back().is_some_and(is_ident))
        .map(|(i, _)| &code[i + word.len()..])
        .filter(|rest| !rest.chars().next().is_some_and(is_ident))
        .collect()
}

#[test]
fn modules_respect_the_dependency_dag() {
    let mut bad = Vec::new();
    for module in modules() {
        assert!(
            SIBLINGS.contains(&module.as_str()),
            "module {module} missing from SIBLINGS in tests/layering.rs"
        );
        let ok = allowed(&module);
        for (path, n, code) in code_lines(&src().join(&module)) {
            for &root in ROOTS {
                // A grouped `use crate::{a::X, b::Y}` would hide its modules
                // from this line scan.
                if after_word(&code, root)
                    .iter()
                    .any(|rest| rest.starts_with("::{"))
                {
                    bad.push(format!(
                        "{path}:{n}: name one module per path, not `{root}::{{…}}`"
                    ));
                }
                for &sibling in SIBLINGS {
                    if sibling == module || ok.contains(&sibling) {
                        continue;
                    }
                    if !after_word(&code, &format!("{root}::{sibling}")).is_empty() {
                        bad.push(format!(
                            "{path}:{n}: `{module}` must not use `{root}::{sibling}`"
                        ));
                    }
                }
            }
        }
    }
    for module in modules() {
        let path = src().join(&module).join("mod.rs");
        let lines = code_of(&std::fs::read_to_string(&path).unwrap());
        for (n, sibling) in mod_rs_super_hits(&module, allowed(&module), &lines) {
            bad.push(format!(
                "src/{module}/mod.rs:{n}: `{module}` must not use `super::{sibling}`"
            ));
        }
    }
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

#[test]
fn mod_rs_single_super_is_scanned() {
    let lines = |text: &str| code_of(text);
    let hits = |text: &str| mod_rs_super_hits("engine", allowed("engine"), &lines(text));
    assert_eq!(hits("use super::uring::ops;"), [(1, "uring")]);
    assert_eq!(hits("use super::{\n    cpus,\n    Foo,\n};"), [(2, "cpus")]);
    assert_eq!(hits("use super::{uring::ops, Foo};"), [(1, "uring")]);
    assert!(hits("use super::{Foo, uring_like};\nlet uring = super::uringx;").is_empty());
    // An allowed sibling, and the two-level form ROOTS already reports.
    let stream = mod_rs_super_hits(
        "stream",
        allowed("stream"),
        &lines("use super::uring::ops;"),
    );
    assert!(stream.is_empty());
    assert!(hits("use super::super::uring::ops;").is_empty());
}

#[test]
fn engine_has_no_external_dependencies() {
    let deps = dependencies();
    let mut bad = Vec::new();
    for (path, n, code) in code_lines(&src().join("engine")) {
        for name in &deps {
            // A path through the dependency, or the bare name brought in
            // (`use slab as s;`, `extern crate libc;`) to be used by alias.
            let imported = ["use", "extern crate"]
                .iter()
                .any(|kw| !after_word(&code, &format!("{kw} {name}")).is_empty());
            if imported
                || after_word(&code, name)
                    .iter()
                    .any(|rest| rest.starts_with("::"))
            {
                bad.push(format!("{path}:{n}: `engine` must not use `{name}`"));
            }
        }
    }
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

#[test]
fn scan_reads_code_not_prose() {
    let text = "use crate::uring; // crate::stream\n\
                /// crate::queue\n\
                let s = \"crate::cpus \\\" crate::backend\"; f::<'a>('\"', crate::harness);\n\
                /* crate::control */ x";
    let lines = code_of(text);
    assert_eq!(lines.len(), 4, "{lines:?}");
    assert_eq!(lines[0].trim_end(), "use crate::uring;");
    assert_eq!(lines[1], "");
    assert_eq!(lines[2], "let s = \"\"; f::<'a>(' ', crate::harness);");
    assert_eq!(lines[3].trim(), "x");
    let deps = dependencies();
    assert!(deps.iter().any(|d| d == "io_uring"), "{deps:?}");
    assert!(!deps.iter().any(|d| d == "ioutgt"), "{deps:?}");
}
