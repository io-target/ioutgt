//! The codec modules must stay sans-IO (CLAUDE.md invariant). The crate
//! boundary used to enforce this; this scan replaces it.
const CODEC: &[&str] = &["spec", "pdu", "identify", "fabrics", "status", "digest"];
const FORBIDDEN: &[&str] = &[
    "tokio",
    "ioutgt::uring",
    "ioutgt::stream",
    "ioutgt::queue",
    "ioutgt::harness",
    "ioutgt::control",
    "ioutgt::backend",
    "crate::tcp",
    "crate::rdma",
    "std::net",
    "std::fs",
];

#[test]
fn codec_modules_are_sans_io() {
    for module in CODEC {
        let path = format!("{}/src/{module}.rs", env!("CARGO_MANIFEST_DIR"));
        let text = std::fs::read_to_string(&path).unwrap();
        for (n, line) in text.lines().enumerate() {
            let code = line.split("//").next().unwrap();
            for bad in FORBIDDEN {
                assert!(!code.contains(bad), "{path}:{}: codec uses `{bad}`", n + 1);
            }
        }
    }
}
