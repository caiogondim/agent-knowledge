//! Who changed a file, and in what causal order: device ids and version vectors.

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};

/// A device in the sync group. Opaque to the engine: the host picks it (an iroh node id, a mesh
/// author key) and keeps it stable across restarts, because version vectors are keyed by it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct DeviceId(String);

impl DeviceId {
    /// Wrap a host-chosen id. Returns `None` for an empty id or one with characters that would
    /// break a conflict-copy file name (`/`, `\`, `.`, whitespace, control characters).
    pub fn new(id: impl Into<String>) -> Option<Self> {
        let id = id.into();
        let valid = !id.is_empty()
            && id
                .chars()
                .all(|c| !c.is_whitespace() && !c.is_control() && !matches!(c, '/' | '\\' | '.'));
        valid.then_some(Self(id))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The first 7 characters, as Syncthing shows a device in a conflict-copy name.
    pub fn short(&self) -> &str {
        match self.0.char_indices().nth(7) {
            Some((end, _)) => &self.0[..end],
            None => &self.0,
        }
    }
}

impl fmt::Display for DeviceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// How two versions of one file relate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Causality {
    /// The same version.
    Equal,
    /// This version has seen every change of the other, and more: it replaces it.
    Greater,
    /// The other version replaces this one.
    Lesser,
    /// Each side has a change the other has not seen: a conflict.
    Concurrent,
}

/// One counter per device that changed the file. A device bumps its own counter on each local
/// change and takes the pointwise max when it accepts a remote version.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionVector {
    counters: BTreeMap<DeviceId, u64>,
}

impl VersionVector {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, device: &DeviceId) -> u64 {
        self.counters.get(device).copied().unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.counters.is_empty()
    }

    /// The actors that have a counter.
    pub fn actors(&self) -> impl Iterator<Item = &DeviceId> {
        self.counters.keys()
    }

    /// How many actors have a counter.
    pub fn len(&self) -> usize {
        self.counters.len()
    }

    /// The version after a local change on `device`.
    #[must_use]
    pub fn bumped(&self, device: &DeviceId) -> Self {
        let mut next = self.clone();
        let counter = next.counters.entry(device.clone()).or_insert(0);
        *counter = counter.saturating_add(1);
        next
    }

    /// The pointwise max: a version that has seen every change of both.
    #[must_use]
    pub fn merged(&self, other: &Self) -> Self {
        let mut merged = self.clone();
        for (device, &theirs) in &other.counters {
            let ours = merged.counters.entry(device.clone()).or_insert(0);
            *ours = (*ours).max(theirs);
        }
        merged
    }

    /// How `self` relates to `other`.
    pub fn compare(&self, other: &Self) -> Causality {
        let mut ahead = false;
        let mut behind = false;
        for device in self.counters.keys().chain(other.counters.keys()) {
            let (ours, theirs) = (self.get(device), other.get(device));
            ahead |= ours > theirs;
            behind |= ours < theirs;
        }
        match (ahead, behind) {
            (false, false) => Causality::Equal,
            (true, false) => Causality::Greater,
            (false, true) => Causality::Lesser,
            (true, true) => Causality::Concurrent,
        }
    }
}

impl FromIterator<(DeviceId, u64)> for VersionVector {
    fn from_iter<I: IntoIterator<Item = (DeviceId, u64)>>(counters: I) -> Self {
        Self {
            counters: counters.into_iter().filter(|(_, counter)| *counter > 0).collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dev(id: &str) -> DeviceId {
        DeviceId::new(id).unwrap()
    }

    #[test]
    fn device_id_rejects_names_that_break_file_names() {
        for bad in ["", "a/b", "a\\b", "a.b", "a b", "a\nb"] {
            assert!(DeviceId::new(bad).is_none(), "{bad:?} should be rejected");
        }
        assert_eq!(dev("charge-dusk").as_str(), "charge-dusk");
    }

    #[test]
    fn short_takes_seven_chars_and_respects_utf8() {
        assert_eq!(dev("ABCDEFGHIJ").short(), "ABCDEFG");
        assert_eq!(dev("abc").short(), "abc");
        assert_eq!(dev("ééééééééé").short(), "ééééééé");
    }

    #[test]
    fn compare_covers_every_causality() {
        let (a, b) = (dev("a"), dev("b"));
        let base = VersionVector::new().bumped(&a);
        assert_eq!(base.compare(&base), Causality::Equal);
        assert_eq!(VersionVector::new().compare(&VersionVector::new()), Causality::Equal);

        let edited = base.bumped(&b);
        assert_eq!(edited.compare(&base), Causality::Greater);
        assert_eq!(base.compare(&edited), Causality::Lesser);

        let on_a = base.bumped(&a);
        let on_b = base.bumped(&b);
        assert_eq!(on_a.compare(&on_b), Causality::Concurrent);
        assert_eq!(on_b.compare(&on_a), Causality::Concurrent);
    }

    #[test]
    fn merged_resolves_a_conflict_into_a_version_greater_than_both() {
        let (a, b) = (dev("a"), dev("b"));
        let base = VersionVector::new().bumped(&a);
        let on_a = base.bumped(&a);
        let on_b = base.bumped(&b);
        let resolved = on_a.merged(&on_b).bumped(&a);
        assert_eq!(resolved.compare(&on_a), Causality::Greater);
        assert_eq!(resolved.compare(&on_b), Causality::Greater);
        assert_eq!(resolved.get(&a), 3);
        assert_eq!(resolved.get(&b), 1);
    }

    #[test]
    fn a_zero_counter_equals_an_absent_one() {
        let a = dev("a");
        let mut explicit = VersionVector::new();
        explicit.counters.insert(a.clone(), 0);
        assert_eq!(explicit.compare(&VersionVector::new()), Causality::Equal);
    }
}
