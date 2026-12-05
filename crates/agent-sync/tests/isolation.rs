//! The seam: agent-sync is sans-IO and wasm-safe, so agent-share (native and browser) and
//! habilis-network can host it. This walks the crate's real dependency tree, transitive deps
//! included, and fails the moment one of them would tie the engine to a runtime, a filesystem
//! watcher or the network layer.

use std::process::Command;

/// Crate-name prefixes that must not appear anywhere in the normal dependency tree.
const FORBIDDEN: &[&str] = &[
    "tokio",
    "async-std",
    "notify",
    "iroh",
    "automerge",
    "agent-share",
    "agent-knowledge",
    "quinn",
    "mio",
];

/// habilis-network crates are forbidden except the transport-free chunk model.
const ALLOWED_HABILIS: &[&str] = &["habilis-network-chunks"];

#[test]
fn the_engine_depends_on_no_runtime_watcher_or_network_crate() {
    let output = Command::new(env!("CARGO"))
        .args([
            "tree",
            "-p",
            "agent-sync",
            "-e",
            "normal",
            "--prefix",
            "none",
            "--format",
            "{p}",
        ])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("cargo tree runs");
    assert!(
        output.status.success(),
        "cargo tree failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let tree = String::from_utf8(output.stdout).expect("utf-8");
    let names: Vec<&str> = tree
        .lines()
        .filter_map(|line| line.split_whitespace().next())
        .filter(|name| *name != "agent-sync")
        .collect();

    for name in &names {
        for forbidden in FORBIDDEN {
            assert!(
                !name.starts_with(forbidden),
                "agent-sync must stay sans-IO: it now depends on `{name}`. Move the I/O into a host adapter."
            );
        }
        if name.starts_with("habilis-network") {
            assert!(
                ALLOWED_HABILIS.contains(name),
                "agent-sync may use habilis-network-chunks only, found `{name}`"
            );
        }
    }
}
