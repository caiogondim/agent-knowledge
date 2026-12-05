//! What happens when two devices changed one file concurrently: who wins, and where the loser
//! is kept. The rules follow Syncthing, so every device picks the same winner without talking.

use crate::model::DeviceId;

/// One side of a conflict, as the engine knows it from the index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Side<'a> {
    /// Modification time in nanoseconds since the Unix epoch.
    pub mtime_ns: i128,
    /// The device that made this version.
    pub device: &'a DeviceId,
    pub deleted: bool,
    /// The content root: the last tie-break, for two versions by one device with one mtime (a
    /// device that lost its index and edited a file without changing its mtime).
    pub root: [u8; 32],
}

/// Which side of a conflict wins.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Winner {
    Left,
    Right,
}

/// The winner of a conflict between two concurrent versions.
///
/// 1. An edit beats a delete: no data is lost to a delete that raced an edit.
/// 2. Otherwise the newer modification time wins.
/// 3. On equal times, the higher device id wins, then the higher content root. Every device sees
///    the same values, so every device picks the same winner.
pub fn winner(left: &Side<'_>, right: &Side<'_>) -> Winner {
    if left.deleted != right.deleted {
        return if left.deleted { Winner::Right } else { Winner::Left };
    }
    match left.mtime_ns.cmp(&right.mtime_ns) {
        std::cmp::Ordering::Greater => Winner::Left,
        std::cmp::Ordering::Less => Winner::Right,
        std::cmp::Ordering::Equal => match left.device.cmp(right.device).then(left.root.cmp(&right.root)) {
            std::cmp::Ordering::Less => Winner::Right,
            _ => Winner::Left,
        },
    }
}

const MARKER: &str = ".sync-conflict-";

/// The path that keeps the losing version: `dir/stem.sync-conflict-YYYYMMDD-HHMMSS-DEVICE.ext`,
/// with the time in UTC and DEVICE the loser's short id. A name with no extension, or whose only
/// dot is the first character, gets the suffix at the end.
pub fn copy_path(path: &str, unix_secs: i64, loser: &DeviceId) -> String {
    let (dir, name) = match path.rfind('/') {
        Some(slash) => (&path[..=slash], &path[slash + 1..]),
        None => ("", path),
    };
    let (stem, ext) = match name.rfind('.') {
        Some(dot) if dot > 0 => (&name[..dot], &name[dot..]),
        _ => (name, ""),
    };
    let (year, month, day, hour, minute, second) = civil_utc(unix_secs);
    format!(
        "{dir}{stem}{MARKER}{year:04}{month:02}{day:02}-{hour:02}{minute:02}{second:02}-{short}{ext}",
        short = loser.short()
    )
}

/// True for a path that `copy_path` made. Such a file syncs like any other, but a host may want
/// to show it to the user.
pub fn is_copy(path: &str) -> bool {
    path.rsplit('/').next().is_some_and(|name| name.contains(MARKER))
}

/// Unix seconds to (year, month, day, hour, minute, second) in UTC, without a clock or a crate.
/// Howard Hinnant's `civil_from_days`.
fn civil_utc(unix_secs: i64) -> (i64, u32, u32, u32, u32, u32) {
    let days = unix_secs.div_euclid(86_400);
    let secs = unix_secs.rem_euclid(86_400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    let (hour, minute, second) = (secs / 3_600, secs % 3_600 / 60, secs % 60);
    // Every value is in range by construction.
    let small = |value: i64| u32::try_from(value).unwrap_or(0);
    (
        year,
        small(month),
        small(day),
        small(hour),
        small(minute),
        small(second),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dev(id: &str) -> DeviceId {
        DeviceId::new(id).unwrap()
    }

    fn side(mtime_ns: i128, device: &DeviceId, deleted: bool) -> Side<'_> {
        Side {
            mtime_ns,
            device,
            deleted,
            root: [0; 32],
        }
    }

    #[test]
    fn same_device_and_mtime_breaks_on_the_root() {
        let a = dev("a");
        let left = Side {
            root: [1; 32],
            ..side(5, &a, false)
        };
        let right = Side {
            root: [2; 32],
            ..side(5, &a, false)
        };
        assert_eq!(winner(&left, &right), Winner::Right);
        assert_eq!(winner(&right, &left), Winner::Left, "both sides agree");
    }

    #[test]
    fn an_edit_beats_a_delete_whatever_the_times() {
        let (a, b) = (dev("a"), dev("b"));
        assert_eq!(winner(&side(1, &a, false), &side(9, &b, true)), Winner::Left);
        assert_eq!(winner(&side(9, &a, true), &side(1, &b, false)), Winner::Right);
    }

    #[test]
    fn newer_mtime_wins_then_higher_device() {
        let (a, b) = (dev("a"), dev("b"));
        assert_eq!(winner(&side(2, &a, false), &side(1, &b, false)), Winner::Left);
        assert_eq!(winner(&side(1, &a, false), &side(2, &b, false)), Winner::Right);
        assert_eq!(winner(&side(5, &a, false), &side(5, &b, false)), Winner::Right);
        assert_eq!(winner(&side(5, &b, false), &side(5, &a, false)), Winner::Left);
    }

    #[test]
    fn winner_is_the_same_from_both_sides() {
        let (a, b) = (dev("a"), dev("b"));
        for (ta, tb) in [(1, 2), (2, 1), (3, 3)] {
            let left = winner(&side(ta, &a, false), &side(tb, &b, false));
            let right = winner(&side(tb, &b, false), &side(ta, &a, false));
            assert_ne!(left, right, "both sides must agree on one winner for ({ta}, {tb})");
        }
    }

    #[test]
    fn copy_path_keeps_dir_and_extension() {
        let loser = dev("CHARGEDUSK9");
        // 2026-12-05 15:35:39 UTC
        let t = 1_796_484_939;
        assert_eq!(
            copy_path("x.md", t, &loser),
            "x.sync-conflict-20261205-153539-CHARGED.md"
        );
        assert_eq!(
            copy_path("notes/2026/a.tar.gz", t, &loser),
            "notes/2026/a.tar.sync-conflict-20261205-153539-CHARGED.gz"
        );
        assert_eq!(
            copy_path("Makefile", t, &loser),
            "Makefile.sync-conflict-20261205-153539-CHARGED"
        );
        assert_eq!(
            copy_path("d/.env", t, &loser),
            "d/.env.sync-conflict-20261205-153539-CHARGED"
        );
    }

    #[test]
    fn copy_path_matches_the_e2e_pattern_and_is_detected() {
        let copy = copy_path("x.md", 0, &dev("venture-dusk"));
        assert_eq!(copy, "x.sync-conflict-19700101-000000-venture.md");
        assert!(is_copy(&copy));
        assert!(is_copy(&format!("dir/{copy}")));
        assert!(!is_copy("x.md"));
        assert!(!is_copy("sync-conflict/x.md"));
    }

    #[test]
    fn civil_utc_handles_leap_years_and_pre_epoch() {
        assert_eq!(civil_utc(0), (1970, 1, 1, 0, 0, 0));
        assert_eq!(civil_utc(951_782_400), (2000, 2, 29, 0, 0, 0));
        assert_eq!(civil_utc(-1), (1969, 12, 31, 23, 59, 59));
        assert_eq!(civil_utc(4_102_444_799), (2099, 12, 31, 23, 59, 59));
    }
}
