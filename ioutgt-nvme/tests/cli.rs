//! Command-line validation of the single `ioutgt-nvme` binary.

use std::process::{Command, Output};

fn run(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_ioutgt-nvme"))
        .args(args)
        .output()
        .expect("run ioutgt-nvme")
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

fn stdout(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).into_owned()
}

#[test]
fn tcp_only_flags_are_rejected_with_rdma() {
    for flag in ["--send-zc", "--no-hdgst", "--no-ddgst"] {
        let out = run(&["--transport", "rdma", flag]);
        assert!(!out.status.success());
        assert!(stderr(&out).contains(flag), "{flag}: {}", stderr(&out));
    }
    let out = run(&["--transport", "rdma", "--recv-buf-mb", "4"]);
    assert!(!out.status.success());
    assert!(stderr(&out).contains("--recv-buf-mb"));
}

#[test]
fn help_lists_transport() {
    let out = run(&["--help"]);
    assert!(stdout(&out).contains("--transport"));
}

#[cfg(not(feature = "rdma"))]
#[test]
fn rdma_without_feature_is_a_clear_error() {
    let out = run(&["--transport", "rdma"]);
    assert!(!out.status.success());
    assert!(stderr(&out).contains("built without the `rdma` feature"));
}

/// A client subcommand needs only a socket path: server-only flag
/// validation must not reject it, whatever transport or flags are named.
#[test]
fn client_subcommands_skip_server_flag_validation() {
    let sock = "/nonexistent/ioutgt-nvme-cli-test.sock";
    let out = run(&["--transport", "rdma", "--send-zc", "stat", "--socket", sock]);
    let err = stderr(&out);
    assert!(!out.status.success());
    assert!(!err.contains("built without"), "{err}");
    assert!(!err.contains("applies only to"), "{err}");
}
