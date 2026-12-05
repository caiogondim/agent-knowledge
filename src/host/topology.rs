//! Which peers a device links to when the mesh is larger than its link cap.
//!
//! Every device sorts the ids the mesh lists, its own included, into a ring, and links to the
//! devices within `max / 2` places of it on either side. The rule is symmetric (A picks B exactly
//! when B picks A), so a dial is never refused by a peer that agrees on the member list, and a
//! device never holds more than `max` links. The ring is connected, so every change still reaches
//! every device: a device that applies a file announces it to its own neighbors, hop by hop.

use std::collections::BTreeSet;

use agent_sync::model::DeviceId;

/// Links per device when `AGENT_KNOWLEDGE_MAX_PEERS` is not set.
pub const DEFAULT_MAX_PEERS: usize = 16;
/// Overrides [`DEFAULT_MAX_PEERS`].
pub const MAX_PEERS_ENV: &str = "AGENT_KNOWLEDGE_MAX_PEERS";
/// The smallest cap that keeps the ring connected: one neighbor on each side.
pub const MIN_MAX_PEERS: usize = 2;

/// The link cap from the environment, or the default.
pub fn max_peers_from_env() -> Result<usize, String> {
    match std::env::var(MAX_PEERS_ENV) {
        Ok(text) => parse_max_peers(&text),
        Err(std::env::VarError::NotPresent) => Ok(DEFAULT_MAX_PEERS),
        Err(error) => Err(format!("{MAX_PEERS_ENV}: {error}")),
    }
}

fn parse_max_peers(text: &str) -> Result<usize, String> {
    match text.trim().parse::<usize>() {
        Ok(max) if max >= MIN_MAX_PEERS => Ok(max),
        _ => Err(format!(
            "{MAX_PEERS_ENV}={text:?}: expected a whole number of at least {MIN_MAX_PEERS}"
        )),
    }
}

/// The peers `me` links to among `peers` (the other devices the mesh lists).
pub fn neighbors<'a>(me: &DeviceId, peers: impl IntoIterator<Item = &'a DeviceId>, max: usize) -> BTreeSet<DeviceId> {
    let others: BTreeSet<&DeviceId> = peers.into_iter().filter(|peer| *peer != me).collect();
    if others.len() <= max {
        return others.into_iter().cloned().collect();
    }
    let mut ring: Vec<&DeviceId> = others.into_iter().collect();
    let at = ring.partition_point(|peer| *peer < me);
    ring.insert(at, me);
    let n = ring.len();
    let reach = (max / 2).max(1);
    (1..=reach)
        .flat_map(|step| [ring[(at + step) % n], ring[(at + n - step) % n]])
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(n: usize) -> Vec<DeviceId> {
        (0..n).map(|i| DeviceId::new(format!("d{i:03}")).unwrap()).collect()
    }

    #[test]
    fn a_small_mesh_links_everyone() {
        let all = ids(5);
        let picked = neighbors(&all[2], &all, 16);
        assert_eq!(picked.len(), 4);
        assert!(!picked.contains(&all[2]));
    }

    #[test]
    fn a_large_mesh_caps_symmetric_and_connected() {
        for (n, max) in [(17, 16), (40, 16), (100, 16), (9, 2), (10, 3), (50, 7)] {
            let all = ids(n);
            let picks: Vec<BTreeSet<DeviceId>> = all.iter().map(|me| neighbors(me, &all, max)).collect();
            for (i, picked) in picks.iter().enumerate() {
                assert!(picked.len() <= max, "{n}/{max}: {} has {} links", all[i], picked.len());
                assert!(!picked.contains(&all[i]));
                for peer in picked {
                    let j = all.iter().position(|d| d == peer).unwrap();
                    assert!(
                        picks[j].contains(&all[i]),
                        "{n}/{max}: {} picks {peer} but not back",
                        all[i]
                    );
                }
            }
            // Every device reaches every other through the links.
            let mut seen = BTreeSet::from([0usize]);
            let mut frontier = vec![0usize];
            while let Some(i) = frontier.pop() {
                for peer in &picks[i] {
                    let j = all.iter().position(|d| d == peer).unwrap();
                    if seen.insert(j) {
                        frontier.push(j);
                    }
                }
            }
            assert_eq!(seen.len(), n, "{n}/{max}: the links split the mesh");
        }
    }

    #[test]
    fn the_cap_parses_and_rejects_values_that_split_the_mesh() {
        assert_eq!(parse_max_peers("16"), Ok(16));
        assert_eq!(parse_max_peers(" 2 "), Ok(2));
        for bad in ["", "0", "1", "-3", "many"] {
            assert!(parse_max_peers(bad).is_err(), "{bad:?}");
        }
    }
}
