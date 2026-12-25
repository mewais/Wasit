//! Smoke test of the sshd harness: a real sshd on localhost, logged into with its harness key.
#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;

use wasit_testkit::sshd::Sshd;

fn tempdir(name: &str) -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!("wtk-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

#[test]
fn harness_key_logs_in_and_runs_a_command() {
    let dir = tempdir("true");
    let sshd = Sshd::builder(&dir).start();
    let st = sshd
        .ssh_command(&sshd.key)
        .arg("true")
        .status()
        .expect("ssh runs");
    assert!(st.success(), "ssh true: {st}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn programs_and_login_env_reach_the_login() {
    let dir = tempdir("env");
    let target = dir.join("probe-target");
    std::fs::write(&target, "#!/bin/sh\necho \"probe $1\"\n").unwrap();
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o755)).unwrap();
    let sshd = Sshd::builder(&dir)
        .program("wasit-probe", &target)
        .login_env("WASIT_TESTKIT_PROBE", "yes")
        .start();
    let out = sshd
        .ssh_command(&sshd.key)
        .arg("wasit-probe hi; echo \"$WASIT_TESTKIT_PROBE $HOME\"")
        .output()
        .expect("ssh runs");
    assert!(out.status.success(), "{:?}", out);
    let text = String::from_utf8_lossy(&out.stdout);
    let home = sshd.remote_home.display().to_string();
    assert_eq!(text, format!("probe hi\nyes {home}\n"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn added_key_runs_its_forced_command() {
    let dir = tempdir("forced");
    let sshd = Sshd::builder(&dir).start();
    let key = sshd.add_key(r#"command="echo forced-ran""#, "");
    let out = sshd
        .ssh_command(&key)
        .arg("this-is-not-run")
        .output()
        .expect("ssh runs");
    assert!(out.status.success(), "{:?}", out);
    assert_eq!(String::from_utf8_lossy(&out.stdout), "forced-ran\n");
    let _ = std::fs::remove_dir_all(&dir);
}
