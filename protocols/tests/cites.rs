//! Checks each citation of Rust code in `protocols/lean/TursoProtocols/Trusted/*.lean`
//! against `protocols/lean/rust-cites.lock`. `protocols/lean/README.md` tells how to
//! update the lockfile.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

const LOCKFILE: &str = "protocols/lean/rust-cites.lock";
const TRUSTED_DIR: &str = "protocols/lean/TursoProtocols/Trusted";
const BLESS_HINT: &str = "BLESS_CITES=1 cargo test -p turso_protocols --test cites";

/// A citation `path:start` or `path:start-end` in a Lean file.
struct Cite {
    lean_file: PathBuf,
    /// The line in the Lean file, for the messages.
    lean_line: usize,
    path: String,
    start: usize,
    end: usize,
    /// The byte range of `start` or `start-end` in the Lean file.
    span: (usize, usize),
}

impl Cite {
    fn key(&self) -> Key {
        (self.path.clone(), self.start, self.end)
    }

    fn place(&self) -> String {
        format!("{}:{}", self.lean_file.display(), self.lean_line)
    }
}

type Key = (String, usize, usize);

fn show(key: &Key) -> String {
    let (path, start, end) = key;
    if start == end {
        format!("{path}:{start}")
    } else {
        format!("{path}:{start}-{end}")
    }
}

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("the crate is in the repository")
        .to_path_buf()
}

fn is_path_char(c: u8) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, b'_' | b'.' | b'/' | b'-')
}

fn digits(text: &[u8], from: usize) -> usize {
    let mut i = from;
    while i < text.len() && text[i].is_ascii_digit() {
        i += 1;
    }
    i
}

/// Finds each `path.rs:N` and `path.rs:N-M` in `text`. A list of ranges after one
/// path, as in `a.rs:1, 5` or `a.rs:1 and 5`, is an error, because the bless mode
/// cannot know the file of the second range.
fn parse_cites(lean_file: &Path, text: &str, errors: &mut Vec<String>) -> Vec<Cite> {
    let bytes = text.as_bytes();
    let mut cites = Vec::new();
    let mut from = 0;
    while let Some(off) = text[from..].find(".rs:") {
        let colon = from + off + 3;
        from = colon + 1;
        if !bytes.get(colon + 1).is_some_and(u8::is_ascii_digit) {
            continue;
        }
        let mut path_start = colon;
        while path_start > 0 && is_path_char(bytes[path_start - 1]) {
            path_start -= 1;
        }
        let path = &text[path_start..colon];
        let lean_line = text[..colon].matches('\n').count() + 1;
        let start_end = digits(bytes, colon + 1);
        let start: usize = text[colon + 1..start_end].parse().unwrap();
        let mut span_end = start_end;
        let mut end = start;
        if bytes.get(start_end) == Some(&b'-')
            && bytes.get(start_end + 1).is_some_and(u8::is_ascii_digit)
        {
            span_end = digits(bytes, start_end + 1);
            end = text[start_end + 1..span_end].parse().unwrap();
        }
        let place = format!("{}:{lean_line}", lean_file.display());
        let rest = text[span_end..].trim_start_matches([',', ' ', '\n', '-']);
        let rest = rest
            .strip_prefix("and ")
            .unwrap_or(rest)
            .trim_start_matches(':');
        if rest.as_bytes().first().is_some_and(u8::is_ascii_digit) {
            errors.push(format!(
                "{place}: `{}` is followed by more line numbers; write the path before each range",
                &text[path_start..span_end]
            ));
        }
        if !path.contains('/') || path.starts_with('/') {
            errors.push(format!(
                "{place}: `{path}` is not a path from the repository root; write the full path"
            ));
            continue;
        }
        cites.push(Cite {
            lean_file: lean_file.to_path_buf(),
            lean_line,
            path: path.to_string(),
            start,
            end,
            span: (colon + 1, span_end),
        });
        from = span_end;
    }
    cites
}

/// FNV-1a, 64 bits. The lockfile needs a stable hash, and the crate has no
/// dependencies.
fn hash(lines: &[String]) -> String {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for (i, line) in lines.iter().enumerate() {
        if i > 0 {
            h = (h ^ u64::from(b'\n')).wrapping_mul(0x0100_0000_01b3);
        }
        for b in line.bytes() {
            h = (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
        }
    }
    format!("{h:016x}")
}

/// The lines of each cited file with the whitespace at the two ends removed.
struct Sources {
    root: PathBuf,
    files: BTreeMap<String, Option<Vec<String>>>,
}

impl Sources {
    fn lines(&mut self, path: &str) -> Option<&Vec<String>> {
        let root = &self.root;
        self.files
            .entry(path.to_string())
            .or_insert_with(|| {
                fs::read_to_string(root.join(path))
                    .ok()
                    .map(|t| t.lines().map(|l| l.trim().to_string()).collect())
            })
            .as_ref()
    }

    /// The hash of the cited lines, or an error when they are not in the file.
    fn hash_of(&mut self, key: &Key) -> Result<String, String> {
        let (path, start, end) = key;
        let Some(lines) = self.lines(path) else {
            return Err(format!("{path} does not exist"));
        };
        if *start < 1 || start > end || *end > lines.len() {
            return Err(format!("{path} has {} lines", lines.len()));
        }
        Ok(hash(&lines[start - 1..*end]))
    }

    /// The start lines of each window of `len` lines in `path` with the hash `h`.
    fn find(&mut self, path: &str, len: usize, h: &str) -> Vec<usize> {
        let Some(lines) = self.lines(path) else {
            return Vec::new();
        };
        (0..(lines.len() + 1).saturating_sub(len))
            .filter(|&s| hash(&lines[s..s + len]) == h)
            .map(|s| s + 1)
            .collect()
    }
}

fn read_lockfile(text: &str) -> BTreeMap<Key, String> {
    let mut lock = BTreeMap::new();
    for line in text.lines() {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (place, h) = line
            .split_once(' ')
            .expect("a lockfile line is `path:range hash`");
        let (path, range) = place
            .rsplit_once(':')
            .expect("a lockfile line has `path:range`");
        let (start, end) = match range.split_once('-') {
            Some((a, b)) => (a.parse().unwrap(), b.parse().unwrap()),
            None => (range.parse().unwrap(), range.parse().unwrap()),
        };
        lock.insert((path.to_string(), start, end), h.to_string());
    }
    lock
}

fn write_lockfile(lock: &BTreeMap<Key, String>) -> String {
    let mut out = String::from(
        "# The hash of each range of Rust lines that protocols/lean/TursoProtocols/Trusted cites.\n\
         # protocols/tests/cites.rs writes this file. Do not edit it.\n",
    );
    for (key, h) in lock {
        out.push_str(&format!("{} {h}\n", show(key)));
    }
    out
}

#[test]
fn rust_cites_match_lockfile() {
    let root = repo_root();
    let bless = std::env::var_os("BLESS_CITES").is_some();
    let mut errors = Vec::new();

    let mut lean_files: Vec<PathBuf> = fs::read_dir(root.join(TRUSTED_DIR))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "lean"))
        .collect();
    lean_files.sort();
    let mut texts = BTreeMap::new();
    let mut cites = Vec::new();
    for file in lean_files {
        let rel = file.strip_prefix(&root).unwrap().to_path_buf();
        let text = fs::read_to_string(&file).unwrap();
        cites.extend(parse_cites(&rel, &text, &mut errors));
        texts.insert(rel, text);
    }
    assert!(!cites.is_empty(), "no Rust citations in {TRUSTED_DIR}");

    let lock_text = fs::read_to_string(root.join(LOCKFILE)).unwrap_or_default();
    let lock = read_lockfile(&lock_text);
    let mut sources = Sources {
        root: root.clone(),
        files: BTreeMap::new(),
    };

    let used: BTreeSet<Key> = cites.iter().map(Cite::key).collect();
    let mut new_lock = BTreeMap::new();
    let mut moved: BTreeMap<Key, Key> = BTreeMap::new();
    for key in &used {
        let users: Vec<String> = cites
            .iter()
            .filter(|c| &c.key() == key)
            .map(Cite::place)
            .collect();
        let users = users.join(", ");
        let actual = match sources.hash_of(key) {
            Ok(h) => h,
            Err(e) => {
                errors.push(format!("{users}: {} is not valid: {e}", show(key)));
                continue;
            }
        };
        match lock.get(key) {
            Some(locked) if *locked == actual => {
                new_lock.insert(key.clone(), actual);
            }
            Some(locked) if bless => {
                let (path, start, end) = key;
                let found = sources.find(path, end - start + 1, locked);
                if let [s] = found[..] {
                    let to = (path.clone(), s, s + end - start);
                    println!("moved {} to {}", show(key), show(&to));
                    new_lock.insert(to.clone(), locked.clone());
                    moved.insert(key.clone(), to);
                } else {
                    new_lock.insert(key.clone(), locked.clone());
                    errors.push(format!(
                        "{users}: the lines of {} changed, and {} places in {path} have the locked lines. \
                         Read the code, update the comment and the range, then bless again",
                        show(key),
                        found.len()
                    ));
                }
            }
            Some(_) => errors.push(format!(
                "{users}: the lines of {} changed. Run `{BLESS_HINT}` to find the moved lines",
                show(key)
            )),
            None if bless => {
                let (path, start, end) = key;
                println!("added {} for {users}:", show(key));
                for (i, line) in sources.lines(path).unwrap()[start - 1..*end].iter().enumerate() {
                    println!("  {:>6} {line}", start + i);
                }
                new_lock.insert(key.clone(), actual);
            }
            None => errors.push(format!(
                "{users}: {} is not in {LOCKFILE}. Run `{BLESS_HINT}` and review the lines that it prints",
                show(key)
            )),
        }
    }
    for key in lock.keys().filter(|k| !used.contains(*k)) {
        if bless {
            println!("removed {}, which no Lean file cites", show(key));
        } else {
            errors.push(format!(
                "{LOCKFILE}: no Lean file cites {}. Run `{BLESS_HINT}`",
                show(key)
            ));
        }
    }

    if bless {
        if !moved.is_empty() {
            for (rel, text) in &texts {
                let mut new_text = text.clone();
                let mut file_cites: Vec<&Cite> =
                    cites.iter().filter(|c| &c.lean_file == rel).collect();
                file_cites.sort_by_key(|c| std::cmp::Reverse(c.span.0));
                for c in file_cites {
                    if let Some((_, s, e)) = moved.get(&c.key()) {
                        let range = if s == e {
                            s.to_string()
                        } else {
                            format!("{s}-{e}")
                        };
                        new_text.replace_range(c.span.0..c.span.1, &range);
                    }
                }
                if new_text != *text {
                    fs::write(root.join(rel), new_text).unwrap();
                }
            }
        }
        fs::write(root.join(LOCKFILE), write_lockfile(&new_lock)).unwrap();
    }
    assert!(errors.is_empty(), "Rust citations:\n{}", errors.join("\n"));
}
