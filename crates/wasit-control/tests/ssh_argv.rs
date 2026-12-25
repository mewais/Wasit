use std::path::Path;

use wasit_control::ssh::{master_argv, ssh_argv, MasterCommand, SshMode, SshProfile, SshTarget};

#[test]
fn isolated_interactive_without_options() {
    let target = SshTarget {
        address: "box".into(),
        ..Default::default()
    };

    let expected: Vec<String> = vec![
        "ssh".into(),
        "-T".into(),
        "-o".into(),
        "ServerAliveInterval=15".into(),
        "-o".into(),
        "ServerAliveCountMax=3".into(),
        "-o".into(),
        "ConnectTimeout=15".into(),
        "-o".into(),
        "RemoteCommand=none".into(),
        "-o".into(),
        "RequestTTY=no".into(),
        "-o".into(),
        "ClearAllForwardings=yes".into(),
        "-o".into(),
        "ForwardX11=no".into(),
        "-o".into(),
        "ForwardAgent=no".into(),
        "-o".into(),
        "ControlMaster=no".into(),
        "-o".into(),
        "ControlPath=none".into(),
        "--".into(),
        "box".into(),
    ];

    assert_eq!(
        ssh_argv(&target, SshMode::Isolated, &SshProfile::Interactive),
        expected
    );
}

#[test]
fn isolated_interactive_with_port_identity_jump_and_options() {
    let target = SshTarget {
        address: "alias".into(),
        user: Some("me".into()),
        port: Some(2022),
        jump: vec!["bastion".into(), "alias".into()],
        identity_file: Some("/k".into()),
        known_hosts_file: Some("/kh".into()),
        options: vec!["ProxyJump=ignored".into(), "Compression=yes".into()],
    };

    let expected: Vec<String> = vec![
        "ssh".into(),
        "-T".into(),
        "-o".into(),
        "ServerAliveInterval=15".into(),
        "-o".into(),
        "ServerAliveCountMax=3".into(),
        "-o".into(),
        "ConnectTimeout=15".into(),
        "-o".into(),
        "RemoteCommand=none".into(),
        "-o".into(),
        "RequestTTY=no".into(),
        "-o".into(),
        "ClearAllForwardings=yes".into(),
        "-o".into(),
        "ForwardX11=no".into(),
        "-o".into(),
        "ForwardAgent=no".into(),
        "-o".into(),
        "ControlMaster=no".into(),
        "-o".into(),
        "ControlPath=none".into(),
        "-J".into(),
        "bastion,alias".into(),
        "-p".into(),
        "2022".into(),
        "-i".into(),
        "/k".into(),
        "-o".into(),
        "IdentitiesOnly=yes".into(),
        "-o".into(),
        "UserKnownHostsFile=/kh".into(),
        "-o".into(),
        "ProxyJump=ignored".into(),
        "-o".into(),
        "Compression=yes".into(),
        "--".into(),
        "me@alias".into(),
    ];

    assert_eq!(
        ssh_argv(&target, SshMode::Isolated, &SshProfile::Interactive),
        expected
    );
}

#[test]
fn sign_in_interactive_escapes_control_path_and_sends_no_remote_command() {
    let control = Path::new("/tmp/ctl%");
    let target = SshTarget {
        address: "host".into(),
        ..Default::default()
    };

    let expected: Vec<String> = vec![
        "ssh".into(),
        "-o".into(),
        "ServerAliveInterval=15".into(),
        "-o".into(),
        "ServerAliveCountMax=3".into(),
        "-o".into(),
        "ConnectTimeout=15".into(),
        "-o".into(),
        "RemoteCommand=none".into(),
        "-o".into(),
        "RequestTTY=no".into(),
        "-o".into(),
        "ClearAllForwardings=yes".into(),
        "-o".into(),
        "ForwardX11=no".into(),
        "-o".into(),
        "ForwardAgent=no".into(),
        "-M".into(),
        "-N".into(),
        "-n".into(),
        "-o".into(),
        "ControlMaster=yes".into(),
        "-o".into(),
        "ControlPath=/tmp/ctl%%".into(),
        "-o".into(),
        "ControlPersist=yes".into(),
        "-E".into(),
        "/tmp/ctl%.log".into(),
        "--".into(),
        "host".into(),
    ];

    assert_eq!(
        ssh_argv(
            &target,
            SshMode::SignIn { control },
            &SshProfile::Interactive
        ),
        expected
    );
}

#[test]
fn sign_in_tty_interactive_backgrounds_after_auth() {
    let control = Path::new("/tmp/tty%/ctl");
    let target = SshTarget {
        address: "box".into(),
        ..Default::default()
    };

    let expected: Vec<String> = vec![
        "ssh".into(),
        "-o".into(),
        "ServerAliveInterval=15".into(),
        "-o".into(),
        "ServerAliveCountMax=3".into(),
        "-o".into(),
        "ConnectTimeout=15".into(),
        "-o".into(),
        "RemoteCommand=none".into(),
        "-o".into(),
        "RequestTTY=no".into(),
        "-o".into(),
        "ClearAllForwardings=yes".into(),
        "-o".into(),
        "ForwardX11=no".into(),
        "-o".into(),
        "ForwardAgent=no".into(),
        "-M".into(),
        "-N".into(),
        "-f".into(),
        "-o".into(),
        "ControlMaster=yes".into(),
        "-o".into(),
        "ControlPath=/tmp/tty%%/ctl".into(),
        "-o".into(),
        "ControlPersist=yes".into(),
        "-E".into(),
        "/tmp/tty%/ctl.log".into(),
        "--".into(),
        "box".into(),
    ];

    assert_eq!(
        ssh_argv(
            &target,
            SshMode::SignInTty { control },
            &SshProfile::Interactive
        ),
        expected
    );
}

#[test]
fn ride_interactive_with_jump_and_control_path_escape() {
    let control = Path::new("/run/100%/ssh/x");
    let target = SshTarget {
        address: "box".into(),
        jump: vec!["chain".into()],
        ..Default::default()
    };

    let expected: Vec<String> = vec![
        "ssh".into(),
        "-T".into(),
        "-o".into(),
        "ServerAliveInterval=15".into(),
        "-o".into(),
        "ServerAliveCountMax=3".into(),
        "-o".into(),
        "ConnectTimeout=15".into(),
        "-o".into(),
        "RemoteCommand=none".into(),
        "-o".into(),
        "RequestTTY=no".into(),
        "-o".into(),
        "ClearAllForwardings=yes".into(),
        "-o".into(),
        "ForwardX11=no".into(),
        "-o".into(),
        "ForwardAgent=no".into(),
        "-o".into(),
        "ControlMaster=no".into(),
        "-o".into(),
        "ControlPath=/run/100%%/ssh/x".into(),
        "-o".into(),
        "BatchMode=yes".into(),
        "-J".into(),
        "chain".into(),
        "--".into(),
        "box".into(),
    ];

    assert_eq!(
        ssh_argv(&target, SshMode::Ride { control }, &SshProfile::Interactive),
        expected
    );
}

#[test]
fn peer_link_isolated_orders_security_before_options() {
    let target = SshTarget {
        address: "peer".into(),
        port: Some(2222),
        known_hosts_file: Some("/known".into()),
        options: vec!["PreferredAuthentications=publickey".into()],
        ..Default::default()
    };

    let expected: Vec<String> = vec![
        "ssh".into(),
        "-T".into(),
        "-o".into(),
        "ServerAliveInterval=15".into(),
        "-o".into(),
        "ServerAliveCountMax=3".into(),
        "-o".into(),
        "ConnectTimeout=15".into(),
        "-o".into(),
        "RemoteCommand=none".into(),
        "-o".into(),
        "RequestTTY=no".into(),
        "-o".into(),
        "ClearAllForwardings=yes".into(),
        "-o".into(),
        "ForwardX11=no".into(),
        "-o".into(),
        "ForwardAgent=no".into(),
        "-o".into(),
        "ControlMaster=no".into(),
        "-o".into(),
        "ControlPath=none".into(),
        "-o".into(),
        "BatchMode=yes".into(),
        "-o".into(),
        "IdentitiesOnly=yes".into(),
        "-o".into(),
        "StrictHostKeyChecking=yes".into(),
        "-o".into(),
        "UserKnownHostsFile=/known".into(),
        "-o".into(),
        "HostKeyAlias=wasl-peer".into(),
        "-p".into(),
        "2222".into(),
        "-o".into(),
        "PreferredAuthentications=publickey".into(),
        "--".into(),
        "peer".into(),
    ];

    assert_eq!(
        ssh_argv(
            &target,
            SshMode::Isolated,
            &SshProfile::PeerLink {
                host_key_alias: "wasl-peer".into(),
            }
        ),
        expected
    );
}

#[test]
fn peer_link_ride_escapes_control_path_and_keeps_host_key_alias() {
    let control = Path::new("/run/link/%C");
    let target = SshTarget {
        address: "peer".into(),
        user: Some("node".into()),
        jump: vec!["front".into(), "peer".into()],
        identity_file: Some("/id".into()),
        known_hosts_file: Some("/kh".into()),
        options: vec!["Compression=yes".into()],
        ..Default::default()
    };

    let expected: Vec<String> = vec![
        "ssh".into(),
        "-T".into(),
        "-o".into(),
        "ServerAliveInterval=15".into(),
        "-o".into(),
        "ServerAliveCountMax=3".into(),
        "-o".into(),
        "ConnectTimeout=15".into(),
        "-o".into(),
        "RemoteCommand=none".into(),
        "-o".into(),
        "RequestTTY=no".into(),
        "-o".into(),
        "ClearAllForwardings=yes".into(),
        "-o".into(),
        "ForwardX11=no".into(),
        "-o".into(),
        "ForwardAgent=no".into(),
        "-o".into(),
        "ControlMaster=no".into(),
        "-o".into(),
        "ControlPath=/run/link/%%C".into(),
        "-o".into(),
        "BatchMode=yes".into(),
        "-o".into(),
        "IdentitiesOnly=yes".into(),
        "-o".into(),
        "StrictHostKeyChecking=yes".into(),
        "-o".into(),
        "UserKnownHostsFile=/kh".into(),
        "-o".into(),
        "HostKeyAlias=wasl-peer".into(),
        "-J".into(),
        "front,peer".into(),
        "-i".into(),
        "/id".into(),
        "-o".into(),
        "Compression=yes".into(),
        "--".into(),
        "node@peer".into(),
    ];

    assert_eq!(
        ssh_argv(
            &target,
            SshMode::Ride { control },
            &SshProfile::PeerLink {
                host_key_alias: "wasl-peer".into(),
            }
        ),
        expected
    );
}

#[test]
fn master_command_argv_matches_forward_block_and_control_path() {
    let control = Path::new("/run/ctrl/%h");
    let target = SshTarget {
        address: "box".into(),
        user: Some("alice".into()),
        port: Some(2022),
        identity_file: Some("/k/id".into()),
        known_hosts_file: Some("/kh".into()),
        options: vec!["Compression=yes".into()],
        ..Default::default()
    };

    let check: Vec<String> = vec![
        "ssh".into(),
        "-O".into(),
        "check".into(),
        "-o".into(),
        "ControlPath=/run/ctrl/%%h".into(),
        "-o".into(),
        "RemoteCommand=none".into(),
        "-o".into(),
        "RequestTTY=no".into(),
        "-o".into(),
        "ClearAllForwardings=yes".into(),
        "-o".into(),
        "ForwardX11=no".into(),
        "-o".into(),
        "ForwardAgent=no".into(),
        "-p".into(),
        "2022".into(),
        "-i".into(),
        "/k/id".into(),
        "-o".into(),
        "IdentitiesOnly=yes".into(),
        "-o".into(),
        "UserKnownHostsFile=/kh".into(),
        "-o".into(),
        "Compression=yes".into(),
        "--".into(),
        "alice@box".into(),
    ];

    let exit = {
        let mut v = check.clone();
        v[2] = "exit".into();
        v
    };

    assert_eq!(master_argv(&target, control, MasterCommand::Check), check);
    assert_eq!(master_argv(&target, control, MasterCommand::Exit), exit);
}
