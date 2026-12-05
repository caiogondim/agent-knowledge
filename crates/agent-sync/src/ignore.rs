//! Which paths never sync.
//!
//! Always ignored: any path with a component that starts with `.`. That covers `.git`, editor
//! swap files, the engine's own metadata dir (`.agent-knowledge/`), its staging files, and the
//! ignore file itself. On top of that, an ignore file (`.agentignore`) lists simple globs:
//!
//! - one pattern per line; blank lines and lines starting with `#` are skipped
//! - `*` matches within one path component, `?` one character, `**` any number of components
//! - a pattern with no `/` matches the name of a file or dir at any depth (`*.log`)
//! - a pattern with a `/` in the middle or at the start is anchored at the root (`/build`, `a/b`)
//! - a trailing `/` matches only dirs, and everything under them (`build/`)
//!
//! Negation (`!`) is deferred.

/// A parsed ignore file. `Ignore::default()` ignores only hidden paths.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Ignore {
    patterns: Vec<Pattern>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Pattern {
    /// The glob split on `/`.
    parts: Vec<String>,
    /// Matches a path from the root rather than a name at any depth.
    anchored: bool,
    /// Matches only a dir (and so everything below it).
    dir_only: bool,
}

impl Ignore {
    /// Parse the text of an ignore file.
    pub fn parse(text: &str) -> Self {
        let patterns = text
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
            .filter_map(|line| {
                let dir_only = line.ends_with('/');
                let body = line.trim_end_matches('/');
                let anchored = body.contains('/');
                let body = body.trim_start_matches('/');
                (!body.is_empty()).then(|| Pattern {
                    parts: body.split('/').map(str::to_owned).collect(),
                    anchored,
                    dir_only,
                })
            })
            .collect();
        Self { patterns }
    }

    /// True if `path` (relative, `/`-separated) must not sync. `is_dir` says whether the path
    /// itself is a dir; its parent components always are.
    pub fn is_ignored(&self, path: &str, is_dir: bool) -> bool {
        let components: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
        if components.is_empty() || components.iter().any(|part| part.starts_with('.')) {
            return true;
        }
        // A path is ignored if it, or any dir above it, matches.
        (1..=components.len()).any(|len| {
            let prefix = &components[..len];
            let prefix_is_dir = len < components.len() || is_dir;
            self.patterns
                .iter()
                .any(|pattern| pattern.matches(prefix, prefix_is_dir))
        })
    }
}

impl Pattern {
    fn matches(&self, path: &[&str], is_dir: bool) -> bool {
        if self.dir_only && !is_dir {
            return false;
        }
        let parts: Vec<&str> = self.parts.iter().map(String::as_str).collect();
        if self.anchored {
            match_parts(&parts, path)
        } else {
            // An unanchored pattern has a single part: match it against the last component.
            path.last().is_some_and(|name| glob(parts[0], name))
        }
    }
}

/// Match glob parts against path components, with `**` spanning any number of components.
fn match_parts(parts: &[&str], path: &[&str]) -> bool {
    match parts.split_first() {
        None => path.is_empty(),
        Some((&"**", rest)) => (0..=path.len()).any(|skip| match_parts(rest, &path[skip..])),
        Some((part, rest)) => path
            .split_first()
            .is_some_and(|(name, path_rest)| glob(part, name) && match_parts(rest, path_rest)),
    }
}

/// Match one component against a glob with `*` and `?`.
fn glob(pattern: &str, name: &str) -> bool {
    let pattern: Vec<char> = pattern.chars().collect();
    let name: Vec<char> = name.chars().collect();
    // Classic two-pointer wildcard match with backtracking to the last `*`.
    let (mut p, mut n) = (0, 0);
    let mut star: Option<(usize, usize)> = None;
    while n < name.len() {
        if p < pattern.len() && (pattern[p] == '?' || pattern[p] == name[n]) {
            p += 1;
            n += 1;
        } else if p < pattern.len() && pattern[p] == '*' {
            star = Some((p, n));
            p += 1;
        } else if let Some((star_p, star_n)) = star {
            p = star_p + 1;
            n = star_n + 1;
            star = Some((star_p, star_n + 1));
        } else {
            return false;
        }
    }
    pattern[p..].iter().all(|&c| c == '*')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hidden_components_are_always_ignored() {
        let none = Ignore::default();
        for path in [
            ".git/config",
            "notes/.x.swp",
            ".agent-knowledge/index",
            ".agentignore",
            "a/.b/c.md",
        ] {
            assert!(none.is_ignored(path, false), "{path}");
        }
        assert!(!none.is_ignored("notes/keep.md", false));
        assert!(none.is_ignored("", true));
    }

    #[test]
    fn unanchored_globs_match_names_at_any_depth() {
        let ignore = Ignore::parse("*.log\n# comment\n\ntmp?\n");
        assert!(ignore.is_ignored("debug.log", false));
        assert!(ignore.is_ignored("a/b/trace.log", false));
        assert!(
            ignore.is_ignored("a/tmp1/x.md", false),
            "a matching dir hides its contents"
        );
        assert!(!ignore.is_ignored("log.md", false));
        assert!(!ignore.is_ignored("tmp12", false));
    }

    #[test]
    fn trailing_slash_matches_only_dirs_and_their_contents() {
        let ignore = Ignore::parse("build/\n");
        assert!(ignore.is_ignored("build", true));
        assert!(ignore.is_ignored("build/out.o", false));
        assert!(ignore.is_ignored("sub/build/out.o", false));
        assert!(!ignore.is_ignored("build", false), "a file named build is not a dir");
    }

    #[test]
    fn a_slash_anchors_the_pattern_at_the_root() {
        let ignore = Ignore::parse("/out\ndocs/*.pdf\n");
        assert!(ignore.is_ignored("out", false));
        assert!(ignore.is_ignored("out/x", false));
        assert!(!ignore.is_ignored("sub/out", false));
        assert!(ignore.is_ignored("docs/a.pdf", false));
        assert!(!ignore.is_ignored("x/docs/a.pdf", false));
        assert!(!ignore.is_ignored("docs/sub/a.pdf", false), "* does not cross a /");
    }

    #[test]
    fn double_star_spans_components() {
        let ignore = Ignore::parse("cache/**/*.bin\n");
        assert!(ignore.is_ignored("cache/a.bin", false));
        assert!(ignore.is_ignored("cache/x/y/a.bin", false));
        assert!(!ignore.is_ignored("cache/x/a.txt", false));
    }

    #[test]
    fn glob_backtracks() {
        assert!(glob("a*b*c", "aXXbYYbc"));
        assert!(glob("*", ""));
        assert!(!glob("a*b", "aXXc"));
        assert!(glob("é?", "éx"));
    }
}
