//! The codec modules must stay sans-IO (CLAUDE.md invariant). The crate
//! boundary used to enforce this; this scan replaces it, as an allowlist.
//! Every path root in a codec module must be one of:
//!
//! - `crate::<codec>`, or `super::<codec>` (the same thing at a codec
//!   module's top level): another codec module, never the transports, the
//!   control plane or the target model;
//! - a crate in [`EXTERNAL`] (minus `std`'s IO modules, [`STD_IO`]);
//! - something the file names itself: `self`, a type (`Self`, `U32`), a
//!   primitive (`u32`), a `mod` it declares, a name its own `use` binds, a
//!   generic function called with a turbofish (`size_of::<T>`), or a lint
//!   tool (`clippy`).
//!
//! Anything else (`tokio`, `ioutgt`, `libc`, `crate::tcp`) fails, so a
//! dependency added to the package later is rejected without editing this
//! test. `use` trees are flattened first: a grouped path hides nothing.

const CODEC: &[&str] = &["spec", "pdu", "identify", "fabrics", "status", "digest"];

/// The crates a codec module may name.
const EXTERNAL: &[&str] = &["std", "core", "zerocopy", "crc32c"];

/// The IO modules of `std`, rejected though `std` is allowed.
const STD_IO: &[&str] = &["net", "fs"];

const PRIMITIVES: &[&str] = &[
    "bool", "char", "str", "f32", "f64", "i8", "i16", "i32", "i64", "i128", "isize", "u8", "u16",
    "u32", "u64", "u128", "usize",
];

/// Tool namespaces of attribute paths (`#[allow(clippy::...)]`).
const TOOLS: &[&str] = &["clippy", "rustfmt"];

/// A token and its 1-based line.
type Tok = (String, usize);

fn is_word(tok: &str) -> bool {
    tok.starts_with(|c: char| c.is_alphabetic() || c == '_')
}

/// `text` as tokens: words (identifiers and keywords), `::`, and single
/// punctuation characters. Comments (`//` tails, doc comments, nested
/// `/* */` blocks) are dropped and each string, char or number literal
/// becomes one opaque token, so prose or a literal naming a path does not
/// count. Lifetimes lose their `'` and read as words, which is harmless:
/// none is followed by `::`.
fn tokens(text: &str) -> Vec<Tok> {
    let mut out = Vec::new();
    let mut line = 1;
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        let at = line;
        match c {
            '\n' => line += 1,
            '/' if chars.peek() == Some(&'/') => while chars.next_if(|&n| n != '\n').is_some() {},
            '/' if chars.peek() == Some(&'*') => {
                chars.next();
                let mut depth = 1;
                while depth > 0
                    && let Some(n) = chars.next()
                {
                    match n {
                        '\n' => line += 1,
                        '/' if chars.next_if_eq(&'*').is_some() => depth += 1,
                        '*' if chars.next_if_eq(&'/').is_some() => depth -= 1,
                        _ => {}
                    }
                }
            }
            '"' => {
                while let Some(n) = chars.next() {
                    match n {
                        '\\' => {
                            // An escaped `"` or `\` must not end the literal.
                            if chars.next() == Some('\n') {
                                line += 1;
                            }
                        }
                        '\n' => line += 1,
                        '"' => break,
                        _ => {}
                    }
                }
                out.push(("\"\"".to_owned(), at));
            }
            '\'' => {
                // A char literal (`'"'`, `'\''`) is one token; a lifetime
                // (`'a`) drops its `'`.
                let mut ahead = chars.clone();
                match (ahead.next(), ahead.next()) {
                    (Some('\\'), _) => {
                        chars.next();
                        chars.next();
                        while chars.next_if(|&n| n != '\'' && n != '\n').is_some() {}
                        chars.next_if_eq(&'\'');
                        out.push(("''".to_owned(), at));
                    }
                    (Some(_), Some('\'')) => {
                        chars.next();
                        chars.next();
                        out.push(("''".to_owned(), at));
                    }
                    _ => {}
                }
            }
            ':' if chars.next_if_eq(&':').is_some() => out.push(("::".to_owned(), at)),
            c if c.is_alphanumeric() || c == '_' => {
                let mut word = c.to_string();
                while let Some(n) = chars.next_if(|&n| n.is_alphanumeric() || n == '_') {
                    word.push(n);
                }
                // A raw string (`r"…"`, `r#"…"#`, `br"…"`) is one token.
                let mut ahead = chars.clone();
                let hashes = std::iter::from_fn(|| ahead.next_if_eq(&'#')).count();
                if matches!(word.as_str(), "r" | "br" | "cr") && ahead.peek() == Some(&'"') {
                    ahead.next();
                    chars = ahead;
                    let close: String = std::iter::once('"')
                        .chain("#".repeat(hashes).chars())
                        .collect();
                    let mut body = String::new();
                    while !body.ends_with(&close)
                        && let Some(n) = chars.next()
                    {
                        line += usize::from(n == '\n');
                        body.push(n);
                    }
                    out.push(("\"\"".to_owned(), at));
                } else if word.starts_with(|c: char| c.is_ascii_digit()) {
                    out.push(("0".to_owned(), at));
                } else {
                    out.push((word, at));
                }
            }
            c if c.is_whitespace() => {}
            c => out.push((c.to_string(), at)),
        }
    }
    out
}

/// The paths a `use` tree imports, flattened, each with the name it binds:
/// `a::{b, c::{self, d as e, *}}` gives `a::b` (`b`), `a::c` (`c`),
/// `a::c::d` (`e`) and `a::c::*` (nothing).
fn flatten(tree: &[&str], mut path: Vec<String>, out: &mut Vec<(Vec<String>, Option<String>)>) {
    for (i, &tok) in tree.iter().enumerate() {
        match tok {
            "::" => {}
            "{" => {
                // Each item between the group's top-level commas is a tree
                // of its own under `path`.
                let (mut depth, mut start) = (0, i + 1);
                for (j, &t) in tree.iter().enumerate().skip(i) {
                    match t {
                        "{" => depth += 1,
                        "," | "}" if depth == 1 => {
                            if j > start {
                                flatten(&tree[start..j], path.clone(), out);
                            }
                            if t == "}" {
                                return;
                            }
                            start = j + 1;
                        }
                        "}" => depth -= 1,
                        _ => {}
                    }
                }
                panic!("unclosed `{{` in a use tree: {tree:?}");
            }
            "as" => {
                out.push((path, tree.get(i + 1).map(|&alias| alias.to_owned())));
                return;
            }
            "*" => {
                path.push("*".to_owned());
                out.push((path, None));
                return;
            }
            "self" if !path.is_empty() => {}
            seg => path.push(seg.to_owned()),
        }
    }
    let binds = path.last().cloned();
    out.push((path, binds));
}

/// Whether a path rooted at `root`, its next segment `next`, is allowed;
/// `local` are the names in scope that the file itself provides.
fn check_root(root: &str, next: &str, local: &[String]) -> Result<(), String> {
    match root {
        "crate" | "super" if CODEC.contains(&next) => Ok(()),
        "crate" | "super" => Err(format!(
            "`{root}::{next}` is not a codec module (allowed: {CODEC:?})"
        )),
        "std" | "core" if STD_IO.contains(&next) => Err(format!("`{root}::{next}` does IO")),
        r if EXTERNAL.contains(&r)
            || r == "self"
            || r.starts_with(char::is_uppercase)
            || PRIMITIVES.contains(&r)
            || TOOLS.contains(&r)
            || local.iter().any(|name| name == r) =>
        {
            Ok(())
        }
        r => Err(format!(
            "path root `{r}` is neither an allowed crate {EXTERNAL:?} \
             nor declared in the file"
        )),
    }
}

/// Every path root in `text` that [`check_root`] rejects, as
/// `"<line>: <why>"`.
fn violations(text: &str) -> Vec<String> {
    let toks = tokens(text);
    let word = |i: usize| toks.get(i).map_or("", |(t, _)| t.as_str());

    // The `use` items, flattened; the modules the file declares; the names
    // its `use`s bind. A `use` path may start at a declared module, but not
    // at a name a `use` binds: `use tokio;` must not vouch for itself.
    let mut uses = Vec::new();
    let mut in_use = vec![false; toks.len()];
    let mut mods = Vec::new();
    let mut bound = Vec::new();
    for i in 0..toks.len() {
        if word(i) == "mod" {
            mods.push(word(i + 1).to_owned());
        }
        if word(i) == "use" && !in_use[i] {
            let end = (i..toks.len())
                .find(|&j| word(j) == ";")
                .unwrap_or(toks.len());
            let tree: Vec<&str> = toks[i + 1..end].iter().map(|(t, _)| t.as_str()).collect();
            let mut paths = Vec::new();
            flatten(&tree, Vec::new(), &mut paths);
            for (path, binds) in paths {
                bound.extend(binds);
                uses.push((toks[i].1, path));
            }
            in_use[i..end].fill(true);
        }
    }
    let local = [mods.as_slice(), bound.as_slice()].concat();

    let mut bad = Vec::new();
    let mut flag = |line: usize, result: Result<(), String>| {
        if let Err(why) = result {
            bad.push(format!("{line}: {why}"));
        }
    };
    for (line, path) in &uses {
        if let Some(root) = path.first() {
            let next = path.get(1).map_or("", String::as_str);
            flag(*line, check_root(root, next, &mods));
        }
    }
    for (i, (tok, line)) in toks.iter().enumerate() {
        if in_use[i] {
            continue;
        }
        let prev = if i == 0 { "" } else { word(i - 1) };
        if tok == "extern" && word(i + 1) == "crate" {
            let name = word(i + 2);
            if !EXTERNAL.contains(&name) {
                flag(
                    *line,
                    Err(format!("`extern crate {name}` is not an allowed crate")),
                );
            }
        } else if tok == "::" && !is_word(prev) && prev != ">" {
            // A leading `::name` is always an external crate.
            let name = word(i + 1);
            if !EXTERNAL.contains(&name) {
                flag(*line, Err(format!("`::{name}` is not an allowed crate")));
            }
        } else if is_word(tok) && word(i + 1) == "::" && prev != "::" && word(i + 2) != "<" {
            flag(*line, check_root(tok, word(i + 2), &local));
        }
    }
    bad
}

#[test]
fn codec_modules_are_sans_io() {
    let mut bad = Vec::new();
    for module in CODEC {
        let path = format!("src/{module}.rs");
        let text =
            std::fs::read_to_string(format!("{}/{path}", env!("CARGO_MANIFEST_DIR"))).unwrap();
        bad.extend(violations(&text).into_iter().map(|v| format!("{path}:{v}")));
    }
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

#[test]
fn scan_rejects_what_the_allowlist_does_not_name() {
    for text in [
        "use tokio;",
        "use tokio as t;",
        "use crate::ctl;",
        "use crate::{pdu, tcp::Conn};",
        "use ::libc::c_int;",
        "use super::rdma;",
        "use std::{fmt, net::TcpStream};",
        "use crate::*;",
        "extern crate tokio;",
        "fn f() { tokio::spawn(g()); }",
        "fn f() -> ioutgt::engine::X { std::fs::read(p) }",
        "#[tokio::main] fn main() {}",
        "struct S { c: crate::config::NvmeConfig }",
    ] {
        assert!(!violations(text).is_empty(), "not rejected: {text}");
    }
    let ok = "use zerocopy::{FromBytes, little_endian::{self as le, U16}};\n\
              use crate::digest; use crate::spec::{Cqe, Sqe};\n\
              // tokio::spawn and crate::tcp in a comment\n\
              /* crate::ctl /* nested */ ioutgt::uring */\n\
              pub mod fes { pub const X: u8 = 1; }\n\
              #[allow(clippy::cast_possible_truncation)]\n\
              fn f<'a>(b: &'a [u8]) -> u32 {\n\
                  let _ = (\"tokio::spawn\", '\"', r#\"crate::tcp\"#, fes::X, le::U32::ZERO);\n\
                  assert!(core::mem::offset_of!(Cqe, cid) == 12);\n\
                  u32::from(size_of::<Sqe>() as u8) + digest::crc32c(b) + crc32c::crc32c(b)\n\
              }\n\
              impl std::fmt::Display for E { fn fmt(&self) -> Self::Out { Self::X } }";
    assert_eq!(violations(ok), Vec::<String>::new());
}
