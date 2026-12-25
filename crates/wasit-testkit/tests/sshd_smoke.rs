//! Smoke test of the sshd harness: a real sshd on localhost, logged into with its harness key.
#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::process::Command;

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

#[test]
fn server_env_is_injected_into_the_session() {
    let dir = tempdir("server-env");
    let sshd = Sshd::builder(&dir)
        .server_env("WASIT_SERVER_ENV", "from-sshd")
        .start();
    let out = sshd
        .ssh_command(&sshd.key)
        .arg(r#"printf %s "$WASIT_SERVER_ENV""#)
        .output()
        .expect("ssh runs");
    assert!(out.status.success(), "{:?}", out);
    assert_eq!(String::from_utf8_lossy(&out.stdout), "from-sshd");
    drop(sshd);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn authorized_keys_can_be_shared_between_instances() {
    let dir = tempdir("shared-auth");
    let shared = dir.join("authorized_keys_shared");
    let sshd1 = Sshd::builder(&dir)
        .name("one")
        .authorized_keys(&shared)
        .start();
    let sshd2 = Sshd::builder(&dir)
        .name("two")
        .authorized_keys(&shared)
        .start();

    let st1 = sshd1
        .ssh_command(&sshd1.key)
        .arg("true")
        .status()
        .expect("ssh runs");
    assert!(st1.success(), "first sshd login");

    let st2 = sshd2
        .ssh_command(&sshd2.key)
        .arg("true")
        .status()
        .expect("ssh runs");
    assert!(st2.success(), "second sshd login");

    let shared_text = std::fs::read_to_string(&shared).unwrap();
    let pub1 = std::fs::read_to_string(sshd1.key.with_extension("pub")).unwrap();
    let pub2 = std::fs::read_to_string(sshd2.key.with_extension("pub")).unwrap();
    assert!(shared_text.contains(pub1.trim()), "shared file has key1");
    assert!(shared_text.contains(pub2.trim()), "shared file has key2");
    assert_eq!(sshd1.authorized_keys_path(), shared);
    assert_eq!(sshd2.authorized_keys_path(), shared);

    drop(sshd1);
    drop(sshd2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn second_port_only_applies_match_block_to_first_port() {
    let dir = tempdir("second-port");
    let sshd = Sshd::builder(&dir)
        .second_port("AuthenticationMethods publickey,keyboard-interactive")
        .start();

    let fail = sshd
        .ssh_command(&sshd.key)
        .arg("true")
        .status()
        .expect("ssh runs");
    assert!(!fail.success(), "port1 should require extra auth: {fail:?}");

    let port2 = sshd.port2.expect("second port available");
    assert_ne!(port2, sshd.port);
    let mut cmd = Command::new("ssh");
    cmd.args([
        "-F",
        "/dev/null",
        "-p",
        &port2.to_string(),
        "-i",
        sshd.key.to_string_lossy().as_ref(),
        "-o",
        "BatchMode=yes",
        "-o",
        "IdentitiesOnly=yes",
        "-o",
        "IdentityAgent=none",
        "-o",
        "StrictHostKeyChecking=yes",
        "-o",
        &format!("UserKnownHostsFile={}", sshd.known_hosts.display()),
        "-o",
        "GlobalKnownHostsFile=/dev/null",
        &format!("{}@127.0.0.1", sshd.user),
        "true",
    ]);
    let ok = cmd.status().expect("ssh runs");
    assert!(ok.success(), "port2 ignores the match block: {ok:?}");

    drop(sshd);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn host_key_and_authorized_keys_paths_are_exposed() {
    let dir = tempdir("paths");
    let sshd = Sshd::builder(&dir).start();
    let host_pub = sshd.host_key_pub();
    let auth = sshd.authorized_keys_path();
    assert!(host_pub.is_file(), "host key pub exists");
    assert!(auth.is_file(), "authorized_keys exists");

    let host_pub_b64 = std::fs::read_to_string(&host_pub)
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .to_string();
    let known = std::fs::read_to_string(&sshd.known_hosts).unwrap();
    assert!(
        known.contains(&host_pub_b64),
        "known_hosts matches host key"
    );
    assert_eq!(auth, sshd.dir.join("authorized_keys"));

    drop(sshd);
    let _ = std::fs::remove_dir_all(&dir);
}
