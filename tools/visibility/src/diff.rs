//! The lines that a branch changes, from `git diff`.

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;

/// The changed lines of each file, as inclusive ranges of line numbers from 1.
/// The files are relative to the workspace root.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Changed {
    files: BTreeMap<String, Vec<(usize, usize)>>,
}

impl Changed {
    /// The lines that the working tree changes, compared with `base`. A file
    /// that git does not track is a new file, so all of its lines changed.
    ///
    /// A generated file has no changed lines. Its generator writes the same
    /// items for each input, so the uses of one item do not decide its
    /// visibility.
    pub(crate) fn from_git(root: &Path, base: &str) -> Result<Changed, String> {
        let diff = git(
            root,
            &[
                "diff",
                "--no-color",
                "--no-ext-diff",
                "--unified=0",
                base,
                "--",
                "*.rs",
            ],
        )?;
        let mut changed = Changed::parse(&diff);
        let untracked = git(
            root,
            &["ls-files", "--others", "--exclude-standard", "--", "*.rs"],
        )?;
        for file in untracked.lines() {
            changed
                .files
                .insert(file.to_string(), vec![(1, usize::MAX)]);
        }
        changed.files.retain(|file, _| {
            !std::fs::read_to_string(root.join(file)).is_ok_and(|text| is_generated(&text))
        });
        Ok(changed)
    }

    #[cfg(test)]
    pub(crate) fn add(&mut self, file: &str, lines: (usize, usize)) {
        self.files.entry(file.to_string()).or_default().push(lines);
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.files.is_empty()
    }

    /// Returns true if a line from `first` to `last` changed in `file`.
    pub(crate) fn touches(&self, file: &str, (first, last): (usize, usize)) -> bool {
        let ranges = self.files.get(file).map(Vec::as_slice).unwrap_or_default();
        ranges.iter().any(|&(lo, hi)| lo <= last && first <= hi)
    }

    /// Parses the output of `git diff --unified=0`.
    fn parse(diff: &str) -> Changed {
        let mut changed = Changed::default();
        let mut file = None;
        for line in diff.lines() {
            if let Some(path) = line.strip_prefix("+++ ") {
                // A deleted file has `+++ /dev/null`.
                file = path.strip_prefix("b/").map(str::to_string);
            } else if let (Some(hunk), Some(file)) = (line.strip_prefix("@@ "), &file) {
                if let Some(range) = new_lines(hunk) {
                    changed.files.entry(file.clone()).or_default().push(range);
                }
            }
        }
        changed
    }
}

/// Returns true if `text` is a file that a generator wrote: its first line
/// starts with `// @generated`.
fn is_generated(text: &str) -> bool {
    text.starts_with("// @generated")
}

/// The new lines of a hunk header, for example `-10,2 +12,3 @@` gives lines
/// 12 to 14. A hunk that only deletes lines gives the lines on both sides of
/// the deletion.
fn new_lines(hunk: &str) -> Option<(usize, usize)> {
    let new = hunk.split(' ').find_map(|part| part.strip_prefix('+'))?;
    let (start, count) = match new.split_once(',') {
        Some((start, count)) => (start.parse::<usize>().ok()?, count.parse::<usize>().ok()?),
        None => (new.parse().ok()?, 1),
    };
    if count == 0 {
        return Some((start, start + 1));
    }
    Some((start, start + count - 1))
}

pub(crate) fn git(root: &Path, args: &[&str]) -> Result<String, String> {
    let output = Command::new("git")
        .args(["-c", "core.quotePath=off"])
        .args(args)
        .current_dir(root)
        .output()
        .map_err(|error| format!("cannot run git: {error}"))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(format!("git {} failed: {}", args.join(" "), stderr.trim()));
    }
    String::from_utf8(output.stdout)
        .map_err(|_| format!("git {} wrote bytes that are not UTF-8", args.join(" ")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_new_lines_of_each_hunk() {
        let diff = "\
diff --git a/core/a.rs b/core/a.rs
index 1..2 100644
--- a/core/a.rs
+++ b/core/a.rs
@@ -3 +3 @@ fn f() {
-old
+new
@@ -10,2 +11,3 @@
@@ -20,4 +23,0 @@
diff --git a/core/gone.rs b/core/gone.rs
--- a/core/gone.rs
+++ /dev/null
@@ -1,5 +0,0 @@
diff --git a/core/new.rs b/core/new.rs
--- /dev/null
+++ b/core/new.rs
@@ -0,0 +1,7 @@
";
        let changed = Changed::parse(diff);
        let expected = BTreeMap::from([
            ("core/a.rs".to_string(), vec![(3, 3), (11, 13), (23, 24)]),
            ("core/new.rs".to_string(), vec![(1, 7)]),
        ]);
        assert_eq!(changed.files, expected);
        assert!(changed.touches("core/a.rs", (13, 20)));
        assert!(changed.touches("core/a.rs", (24, 24)));
        assert!(!changed.touches("core/a.rs", (4, 10)));
        assert!(!changed.touches("core/b.rs", (1, 100)));
    }

    #[test]
    fn a_generated_file_starts_with_the_mark() {
        assert!(is_generated(
            "// @generated by a tool.\n// Do not edit.\npub struct A;\n"
        ));
        assert!(!is_generated("//! A module.\n// @generated\n"));
        assert!(!is_generated(""));
    }
}
