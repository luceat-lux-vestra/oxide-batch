//! End-to-end negative fixture for the real repository-wide retained-evidence policy verifier.

#![allow(clippy::expect_used)]

use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

static FIXTURE_SEQUENCE: AtomicU64 = AtomicU64::new(0);

struct Fixture {
    source_root: PathBuf,
    root: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let source_root = manifest_dir
            .parent()
            .expect("xtask must live directly under the workspace root")
            .to_path_buf();
        let sequence = FIXTURE_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "oxide-batch-retained-evidence-policy-{}-{sequence}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);

        let output = Command::new("git")
            .arg("-C")
            .arg(&source_root)
            .args(["worktree", "add", "--detach", "--quiet"])
            .arg(&root)
            .arg("HEAD")
            .output()
            .expect("git worktree add must run");
        assert!(
            output.status.success(),
            "could not create retained-evidence fixture worktree: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        Self { source_root, root }
    }

    fn replace_once(&self, relative: &str, from: &str, to: &str) {
        let path = self.root.join(relative);
        let text = fs::read_to_string(&path).expect("fixture file must be readable");
        assert_eq!(
            text.matches(from).count(),
            1,
            "fixture mutation anchor must occur exactly once in {}",
            path.display()
        );
        fs::write(&path, text.replacen(from, to, 1)).expect("fixture file must be writable");
    }

    fn run_policy_check(&self) -> Output {
        Command::new(env!("CARGO_BIN_EXE_retained_evidence_policy"))
            .current_dir(&self.root)
            .output()
            .expect("retained-evidence policy verifier must run")
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = Command::new("git")
            .arg("-C")
            .arg(&self.source_root)
            .args(["worktree", "remove", "--force"])
            .arg(&self.root)
            .status();
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn rejection_failure(output: &Output, expected: &str) -> Option<String> {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    if output.status.success() || !stderr.contains(expected) {
        Some(format!(
            "expected rejection {expected:?}; status={}\nstdout:\n{stdout}\nstderr:\n{stderr}",
            output.status
        ))
    } else {
        None
    }
}

#[test]
fn rejects_retained_evidence_policy_drift() {
    // Git worktree add/remove mutate shared repository metadata. Use one
    // isolated checkout and restore the policy between cases rather than
    // racing four worktree lifecycles in the Rust test harness.
    let fixture = Fixture::new();
    let relative = "docs/engineering/retained-evidence-policy.json";
    let path = fixture.root.join(relative);
    let original = fs::read_to_string(&path).expect("fixture policy must be readable");

    let mut failures = Vec::new();
    for (from, to, expected) in [
        (
            "\"canonical_verdict\": \"violations\"",
            "\"canonical_verdict\": \"producer-passed\"",
            "canonical verdict must remain the violations collection",
        ),
        (
            "\"integrity_authority\": \"cargo xtask evidence\"",
            "\"integrity_authority\": \"cargo xtask evidence-freshness\"",
            "retained evidence integrity authority must remain cargo xtask evidence",
        ),
        (
            "\"freshness_merge_policy\": \"semantic-impact\"",
            "\"freshness_merge_policy\": \"always-required\"",
            "retained-evidence freshness merge policy must remain semantic-impact",
        ),
        (
            "\"classification\": \"release-security\"",
            "\"classification\": \"informational\"",
            "must be classified release-security",
        ),
    ] {
        fixture.replace_once(relative, from, to);
        let output = fixture.run_policy_check();
        fs::write(&path, &original).expect("fixture policy must be restored");
        if let Some(failure) = rejection_failure(&output, expected) {
            failures.push(failure);
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}
