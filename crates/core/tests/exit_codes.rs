//! The standalone binary's CI exit-code contract: 0 pass, 1 policy violation,
//! 2 no verdict (see "CI Exit Codes & Failure Modes" in the README).

use std::path::PathBuf;
use std::process::{Command, Stdio};

fn example() -> String {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/pipeline_simple.py")
        .to_string_lossy()
        .into_owned()
}

fn run(args: &[&str]) -> i32 {
    Command::new(env!("CARGO_BIN_EXE_pybeamguard"))
        .args(args)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .unwrap()
        .code()
        .unwrap()
}

fn temp_file(name: &str, text: &str) -> String {
    let path = std::env::temp_dir().join(format!("pybeamguard-{}-{name}", std::process::id()));
    std::fs::write(&path, text).unwrap();
    path.to_string_lossy().into_owned()
}

#[test]
fn pass_violation_and_help() {
    let example = example();
    assert_eq!(run(&["analyze", &example]), 0);
    assert_eq!(run(&["analyze", &example, "--fail-on", "critical"]), 0);
    assert_eq!(run(&["analyze", &example, "--fail-on", "info"]), 1);
    assert_eq!(run(&["--help"]), 0);
    assert_eq!(run(&["--version"]), 0);
}

#[test]
fn usage_errors_are_2() {
    let example = example();
    assert_eq!(run(&[]), 2);
    assert_eq!(run(&["analyse"]), 2);
    assert_eq!(run(&["analyze"]), 2);
    // Used to be skipped, which switched the gate off and exited 0.
    assert_eq!(run(&["analyze", &example, "--fial-on", "info"]), 2);
    assert_eq!(run(&["analyze", &example, "--format", "xml"]), 2);
    assert_eq!(run(&["analyze", &example, "--fail-on", "severe"]), 2);
    assert_eq!(run(&["analyze", &example, "--fail-on"]), 2);
}

#[test]
fn missing_or_unreadable_inputs_are_2() {
    let example = example();
    assert_eq!(run(&["analyze", "/no/such/pipeline.py"]), 2);
    let plain = temp_file("plain.py", "x = 1\n");
    assert_eq!(run(&["analyze", &plain]), 2);
    let profile = temp_file("profile.json", r#"{"key_cardinalty": 5}"#);
    assert_eq!(run(&["analyze", &example, "--data-profile", &profile]), 2);
    let rules = temp_file("rules.yaml", "hotkye: {}\n");
    assert_eq!(run(&["analyze", &example, "--rules", &rules]), 2);
    assert_eq!(run(&["analyze", &example, "--rules", "/no/such.yaml"]), 2);
    for path in [plain, profile, rules] {
        std::fs::remove_file(path).ok();
    }
}
