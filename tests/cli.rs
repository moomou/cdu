use serde_json::Value;
use std::{fs, path::Path, process::Command};

fn command(root: &Path, cache: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_cdu"));
    command.arg(root).arg("--cache-dir").arg(cache);
    command
}

#[test]
fn separate_processes_reuse_the_index_without_a_daemon() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("root");
    let cache = temp.path().join("cache");
    fs::create_dir(&root).unwrap();
    fs::write(root.join("file"), "one").unwrap();
    for mode in ["full", "incremental"] {
        let output = command(&root, &cache)
            .args(["--quick", "--json", "--summary"])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let snapshot: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(snapshot["report"]["mode"], mode);
        if mode == "incremental" {
            assert_eq!(snapshot["report"]["counters"]["directories_enumerated"], 0);
            assert_eq!(snapshot["report"]["counters"]["files_statted"], 0);
        }
    }
    let output = command(&root, &cache)
        .args(["--cached", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let snapshot: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(snapshot["report"]["mode"], "cached");
    assert!(snapshot["report"]["audit"].is_null());
    assert_eq!(snapshot["entries"][0]["name"], "file");
}

#[test]
fn an_unestablished_error_target_has_a_distinct_exit_status() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("root");
    let cache = temp.path().join("cache");
    fs::create_dir(&root).unwrap();
    for i in 0..10 {
        fs::write(root.join(format!("file-{i}")), "one").unwrap();
    }
    assert!(
        command(&root, &cache)
            .args(["--quick", "--summary"])
            .output()
            .unwrap()
            .status
            .success()
    );
    let output = command(&root, &cache)
        .args([
            "--json",
            "--summary",
            "--priority",
            "0",
            "--sample",
            "0",
            "--max-delta-bytes",
            "1MiB",
            "--error-bytes",
            "1KiB",
        ])
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let snapshot: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(snapshot["report"]["audit"]["disk"]["interval"].is_null());
}

#[test]
fn invalid_confidence_and_byte_limits_are_rejected() {
    for args in [
        vec!["--confidence", "NaN", "--summary"],
        vec!["--confidence", "1", "--summary"],
        vec!["--max-delta-bytes", "18446744073709551615TiB"],
        vec!["--error-bytes", "1KiB"],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_cdu"))
            .args(args)
            .output()
            .unwrap();
        assert!(!output.status.success());
    }
}

#[test]
fn subdirectory_reuses_ancestor_index_by_default_and_respects_no_parent_cache() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("root");
    let a = root.join("a");
    let deep = a.join("deep");
    let b = root.join("b");
    fs::create_dir_all(&deep).unwrap();
    fs::create_dir_all(&b).unwrap();
    fs::write(deep.join("file"), b"hello").unwrap();
    fs::write(b.join("other"), b"world").unwrap();
    let cache = temp.path().join("cache");

    let initial = command(&root, &cache)
        .args(["--quick", "--json", "--summary"])
        .output()
        .unwrap();
    assert!(
        initial.status.success(),
        "{}",
        String::from_utf8_lossy(&initial.stderr)
    );

    let root_cache_path = command(&root, &cache).arg("--cache-path").output().unwrap();
    let deep_cache_path = command(&deep, &cache).arg("--cache-path").output().unwrap();
    let isolated_cache_path = command(&deep, &cache)
        .args(["--no-parent-cache", "--cache-path"])
        .output()
        .unwrap();
    assert_eq!(root_cache_path.stdout, deep_cache_path.stdout);
    assert_ne!(root_cache_path.stdout, isolated_cache_path.stdout);

    let reused = command(&a, &cache)
        .args(["--quick", "--json"])
        .output()
        .unwrap();
    assert!(
        reused.status.success(),
        "{}",
        String::from_utf8_lossy(&reused.stderr)
    );
    let snapshot: Value = serde_json::from_slice(&reused.stdout).unwrap();
    assert_eq!(snapshot["report"]["mode"], "targeted");
    assert_eq!(snapshot["report"]["complete"], true);
    assert_eq!(snapshot["report"]["counters"]["directories_enumerated"], 0);
    assert_eq!(snapshot["report"]["counters"]["files_statted"], 0);
    assert_eq!(snapshot["entries"][0]["name"], "deep");
    assert_eq!(snapshot["totals"], snapshot["report"]["totals"]);

    let cached = command(&a, &cache)
        .args(["--cached", "--json"])
        .output()
        .unwrap();
    assert!(
        cached.status.success(),
        "{}",
        String::from_utf8_lossy(&cached.stderr)
    );
    let cached_snapshot: Value = serde_json::from_slice(&cached.stdout).unwrap();
    assert_eq!(cached_snapshot["report"]["mode"], "cached");
    assert_eq!(cached_snapshot["entries"][0]["name"], "deep");

    // Targeted exact refresh updates only the requested subtree and satisfies --error-bytes.
    fs::write(deep.join("file"), [7u8; 4096]).unwrap();
    fs::write(b.join("other"), [9u8; 8192]).unwrap();
    let exact = command(&a, &cache)
        .args([
            "--exact",
            "--json",
            "--summary",
            "--max-delta-bytes",
            "1MiB",
            "--error-bytes",
            "1KiB",
        ])
        .output()
        .unwrap();
    assert!(
        exact.status.success(),
        "{}",
        String::from_utf8_lossy(&exact.stderr)
    );
    let exact_snapshot: Value = serde_json::from_slice(&exact.stdout).unwrap();
    assert_eq!(exact_snapshot["report"]["mode"], "targeted_full");
    assert_eq!(exact_snapshot["report"]["complete"], true);
    assert_eq!(exact_snapshot["report"]["counters"]["files_statted"], 1);
    assert_eq!(exact_snapshot["totals"], exact_snapshot["report"]["totals"]);

    // Sibling b was not re-statted when refreshing a.
    let cached_b = command(&b, &cache)
        .args(["--cached", "--json"])
        .output()
        .unwrap();
    assert!(cached_b.status.success());
    let b_snapshot: Value = serde_json::from_slice(&cached_b.stdout).unwrap();
    assert_eq!(b_snapshot["entries"][0]["totals"]["apparent_bytes"], 5);
}

#[test]
fn subdirectory_reuse_isolates_unrelated_ancestor_errors() {
    use std::os::unix::fs::PermissionsExt;
    if unsafe { libc::geteuid() } == 0 {
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("root");
    let blocked = root.join("blocked");
    let good = root.join("good");
    fs::create_dir_all(&blocked).unwrap();
    fs::create_dir_all(&good).unwrap();
    fs::write(good.join("ok"), b"contents").unwrap();
    fs::set_permissions(&blocked, fs::Permissions::from_mode(0o0)).unwrap();
    let cache = temp.path().join("cache");

    let root_out = command(&root, &cache)
        .args(["--quick", "--json", "--summary"])
        .output()
        .unwrap();
    let good_out = command(&good, &cache)
        .args(["--quick", "--json", "--summary"])
        .output()
        .unwrap();
    fs::set_permissions(&blocked, fs::Permissions::from_mode(0o700)).unwrap();

    assert!(root_out.status.success());
    let root_json: Value = serde_json::from_slice(&root_out.stdout).unwrap();
    assert_eq!(root_json["report"]["complete"], false);
    assert_eq!(root_json["totals"]["errors"], 1);

    assert!(
        good_out.status.success(),
        "{}",
        String::from_utf8_lossy(&good_out.stderr)
    );
    let good_json: Value = serde_json::from_slice(&good_out.stdout).unwrap();
    assert_eq!(good_json["report"]["complete"], true);
    assert_eq!(good_json["totals"]["errors"], 0);
    assert_eq!(good_json["report"]["counters"]["directories_enumerated"], 0);
}

#[test]
fn terminal_navigation_and_cancellation_restore_the_terminal() {
    let output = Command::new("python3")
        .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/terminal.py"))
        .env("CDU_TEST_BINARY", env!("CARGO_BIN_EXE_cdu"))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}
