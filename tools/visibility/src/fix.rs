//! Changes the visibility of items in the source files.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// Replaces the `pub...` at `bytes` in `file` with `text`. For a private field,
/// `bytes` is the empty range before the field, and `text` ends with a space.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Edit {
    /// The file, relative to the workspace root.
    pub(crate) file: String,
    pub(crate) bytes: (usize, usize),
    /// The new visibility. Empty for a private item.
    pub(crate) text: String,
}

/// The text of the files before the edits.
pub(crate) struct Originals(Vec<(PathBuf, String)>);

impl Originals {
    pub(crate) fn restore(self) -> std::io::Result<()> {
        for (path, text) in self.0 {
            std::fs::write(path, text)?;
        }
        Ok(())
    }

    pub(crate) fn files(&self) -> impl Iterator<Item = &Path> {
        self.0.iter().map(|(path, _)| path.as_path())
    }
}

/// Applies the edits, and returns the text of the files before the edits.
pub(crate) fn apply(root: &Path, edits: &[Edit]) -> Result<Originals, String> {
    let mut by_file: BTreeMap<&str, Vec<&Edit>> = BTreeMap::new();
    for edit in edits {
        by_file.entry(&edit.file).or_default().push(edit);
    }
    let mut originals = Vec::new();
    for (file, edits) in by_file {
        let path = root.join(file);
        let text = std::fs::read_to_string(&path)
            .map_err(|error| format!("cannot read {file}: {error}"))?;
        let new = edit_text(&text, &edits).map_err(|error| format!("{file}: {error}"))?;
        std::fs::write(&path, new).map_err(|error| format!("cannot write {file}: {error}"))?;
        originals.push((path, text));
    }
    Ok(Originals(originals))
}

fn edit_text(text: &str, edits: &[&Edit]) -> Result<String, String> {
    let mut edits = edits.to_vec();
    // From the end of the file, so that the byte offsets of the other edits
    // stay correct.
    edits.sort_by_key(|edit| std::cmp::Reverse(edit.bytes.0));
    let mut out = text.to_string();
    for edit in edits {
        let (lo, mut hi) = edit.bytes;
        let old = text
            .get(lo..hi)
            .ok_or_else(|| format!("no text at bytes {lo}..{hi}"))?;
        if lo != hi && !old.starts_with("pub") {
            return Err(format!("expected `pub` at bytes {lo}..{hi}, found `{old}`"));
        }
        if edit.text.is_empty() {
            hi += text[hi..].len() - text[hi..].trim_start_matches([' ', '\t']).len();
        }
        out.replace_range(lo..hi, &edit.text);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replaces_and_removes_visibilities() {
        let text = "pub struct S {\n    pub(crate) a: u8,\n}\npub  fn f() {}\nstruct T(u8);\n";
        let edit = |lo, hi, text: &str| Edit {
            file: "a.rs".into(),
            bytes: (lo, hi),
            text: text.into(),
        };
        let edits = [
            edit(19, 29, "pub(super)"),
            edit(0, 3, "pub(crate)"),
            edit(39, 42, ""),
            edit(63, 63, "pub "),
        ];
        let edits: Vec<&Edit> = edits.iter().collect();
        let expected =
            "pub(crate) struct S {\n    pub(super) a: u8,\n}\nfn f() {}\nstruct T(pub u8);\n";
        assert_eq!(edit_text(text, &edits), Ok(expected.to_string()));
        let wrong = edit(4, 10, "");
        assert!(edit_text(text, &[&wrong])
            .unwrap_err()
            .contains("expected `pub`"));
    }
}
