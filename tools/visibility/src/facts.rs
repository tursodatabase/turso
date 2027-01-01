//! The facts that the driver writes for each crate that it compiles, and that
//! the command reads.
//!
//! The first line of a facts file identifies the code of the tool, so that
//! the command does not read the facts of an other version of the tool. The
//! facts follow in JSON.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use serde::{Deserialize, Serialize};

/// The first line of a facts file. A change to the code of the tool changes
/// it.
const VERSION: &str = concat!(
    "turso-visibility facts ",
    env!("TURSO_VISIBILITY_CODE_HASH")
);

/// The place of a definition: its file, relative to the workspace root, and
/// the byte offset of its name in the file, for example `core/lib.rs:1234`.
/// A crate root has the key `<file>:crate`. The lib build and the test build
/// of a crate give the same key to a definition.
pub(crate) type Key = String;

/// A visibility.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) enum Vis {
    /// `pub`.
    Public,
    /// Visible in the module with this key and in its descendants.
    In(Key),
}

/// A module. The crate root has no parent.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Module {
    pub(crate) parent: Option<Key>,
    pub(crate) name: String,
}

/// An item or a field that has `pub` in the source, a private field of a
/// struct, or an item that has the visibility of its container.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Item {
    /// For example "method `Pager::new`".
    pub(crate) desc: String,
    /// The name of the item. For a trait, also the names of its items: a
    /// method call needs the trait, but code names only the method.
    pub(crate) names: Vec<String>,
    /// The module that contains the item. For a field, the module of the
    /// struct. For an associated item, the module of the `impl` block.
    pub(crate) home: Key,
    pub(crate) vis: Vis,
    /// The file of the item, relative to the workspace root.
    pub(crate) file: String,
    /// The byte range of `pub...` in the file. For a private field, the empty
    /// range where `pub...` goes.
    pub(crate) vis_bytes: (usize, usize),
    /// The first and the last line of the declaration, without the body and
    /// without the attributes.
    pub(crate) head_lines: (usize, usize),
    pub(crate) marker: Option<Marker>,
    /// The struct of a field, or the self type of an associated item. Other
    /// crates reach the item only through its container.
    pub(crate) container: Option<Key>,
    /// True if other crates can reach the item. Then `rustc` does not report
    /// the item as unused, even if no code uses it.
    pub(crate) reachable: bool,
    /// True if a build without `cfg(test)` compiles the item.
    pub(crate) in_normal_build: bool,
    /// True if `rustc` counts the item as used even if no code uses it: for
    /// example with `allow(dead_code)` or `#[no_mangle]`.
    pub(crate) always_used: bool,
    /// True for a variant, a field of a variant, and a method of a trait. Such
    /// an item has the visibility of its container, so the tool does not
    /// change it. But if the container gets a lower visibility, `rustc` can
    /// report the item as unused.
    pub(crate) inherited: bool,
}

/// A struct that has fields. The struct rule gives a visibility to its fields:
/// private if the struct has methods, and the visibility of the struct if it
/// has no methods.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Struct {
    pub(crate) vis: Vis,
    /// The first and the last line of the declaration, without the body and
    /// without the attributes.
    pub(crate) head_lines: (usize, usize),
    /// True if an `impl` block gives the struct a function. A trait `impl`
    /// block that a derive wrote does not count.
    pub(crate) has_methods: bool,
    /// The fields of the struct. Each field is also an item, also if it is
    /// private.
    pub(crate) fields: BTreeSet<Key>,
    /// The fields that have a type with less visibility than the struct. If
    /// such a field gets the visibility of the struct, `rustc` warns about a
    /// private type in the interface.
    pub(crate) hidden_types: BTreeSet<Key>,
}

/// A `keep_visibility` attribute.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Marker {
    pub(crate) bytes: (usize, usize),
    pub(crate) lines: (usize, usize),
}

/// A lower limit for the visibility of an item, from a rule other than its
/// uses.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) struct Bound {
    /// The item that the bound applies to.
    pub(crate) item: Key,
    pub(crate) at_least: Vis,
    /// The item whose signature uses `item`. The bound is never wider than the
    /// visibility of this item. `None` for a re-export: `pub use` cannot be
    /// wider than the item that it re-exports.
    pub(crate) from: Option<Key>,
}

/// A use of a definition in a module.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) struct Use {
    pub(crate) item: Key,
    pub(crate) module: Key,
    /// False if the use only writes a field. `rustc` reports a field that
    /// code writes but does not read.
    pub(crate) reads: bool,
    /// False if the `dead_code` lint of `rustc` does not count the use: a path
    /// in a pattern, and the code that `#[derive(Debug)]` and
    /// `#[derive(Clone)]` make.
    pub(crate) counts: bool,
    /// True if the use is in a build with `cfg(test)`.
    pub(crate) in_test_build: bool,
}

/// A crate, and the code of the crate that the builds do not compile.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Crate {
    /// The directory of the package, relative to the workspace root.
    pub(crate) dir: String,
    /// True if other crates can use the crate.
    pub(crate) library: bool,
    /// The names in the code of the crate that the builds do not compile.
    pub(crate) unseen: BTreeSet<String>,
    /// The names in code that other crates compile: the doctests and the
    /// exported macros of the crate.
    pub(crate) external: BTreeSet<String>,
}

#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Facts {
    pub(crate) modules: BTreeMap<Key, Module>,
    pub(crate) items: BTreeMap<Key, Item>,
    /// The structs that have fields.
    pub(crate) structs: BTreeMap<Key, Struct>,
    pub(crate) uses: BTreeSet<Use>,
    pub(crate) bounds: BTreeSet<Bound>,
    /// The crates, by the key of the crate root. The command adds a package
    /// that no build compiled, with the key `<package directory>:package`.
    pub(crate) crates: BTreeMap<Key, Crate>,
    /// The source files that the builds compiled, relative to the workspace
    /// root.
    pub(crate) files: BTreeSet<String>,
    /// The packages that the code of each package can use: its path
    /// dependencies of all kinds, and their dependencies. The command adds
    /// them. They are not in the facts files.
    #[serde(skip)]
    pub(crate) packages: BTreeMap<String, BTreeSet<String>>,
}

impl Facts {
    pub(crate) fn merge(&mut self, other: Facts) {
        self.modules.extend(other.modules);
        for (key, item) in other.items {
            match self.items.entry(key) {
                Entry::Vacant(entry) => {
                    entry.insert(item);
                }
                // The lib build and the test build of a crate both have the
                // item.
                Entry::Occupied(mut entry) => {
                    let known = entry.get_mut();
                    known.reachable |= item.reachable;
                    known.in_normal_build |= item.in_normal_build;
                    known.always_used |= item.always_used;
                }
            }
        }
        for (key, strukt) in other.structs {
            match self.structs.entry(key) {
                Entry::Vacant(entry) => {
                    entry.insert(strukt);
                }
                // The lib build and the test build of a crate both have the
                // struct. Only the test build has the code with `cfg(test)`.
                Entry::Occupied(mut entry) => {
                    let known = entry.get_mut();
                    known.has_methods |= strukt.has_methods;
                    known.fields.extend(strukt.fields);
                    known.hidden_types.extend(strukt.hidden_types);
                }
            }
        }
        self.uses.extend(other.uses);
        self.bounds.extend(other.bounds);
        // The lib build and the test build of a crate both have the crate.
        for (key, krate) in other.crates {
            let known = self.crates.entry(key).or_default();
            known.dir = krate.dir;
            known.library |= krate.library;
            known.unseen.extend(krate.unseen);
            known.external.extend(krate.external);
        }
        self.files.extend(other.files);
    }

    pub(crate) fn write(&self, path: &Path) -> std::io::Result<()> {
        let json =
            serde_json::to_string(self).expect("the keys of all maps in the facts are strings");
        std::fs::write(path, format!("{VERSION}\n{json}"))
    }

    /// Returns `None` if the file does not exist, or if an other version of
    /// the tool wrote it.
    pub(crate) fn read(path: &Path) -> Option<Facts> {
        let text = std::fs::read_to_string(path).ok()?;
        let (version, json) = text.split_once('\n')?;
        if version != VERSION {
            return None;
        }
        let facts = serde_json::from_str(json)
            .unwrap_or_else(|error| panic!("bad facts in {}: {error}", path.display()));
        Some(facts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_and_reads_the_same_facts() {
        let mut facts = Facts::default();
        let root = "a/lib.rs:crate".to_string();
        let module = Module {
            parent: None,
            name: "crate".into(),
        };
        facts.modules.insert(root.clone(), module);
        let module = Module {
            parent: Some(root.clone()),
            name: "m".into(),
        };
        facts.modules.insert("a/lib.rs:10".into(), module);
        let item = Item {
            desc: "function `m::f`".into(),
            names: vec!["f".into()],
            home: "a/lib.rs:10".into(),
            vis: Vis::Public,
            file: "a/lib.rs".into(),
            vis_bytes: (20, 23),
            head_lines: (3, 4),
            marker: Some(Marker {
                bytes: (5, 15),
                lines: (2, 2),
            }),
            container: None,
            reachable: true,
            in_normal_build: false,
            always_used: true,
            inherited: false,
        };
        facts.items.insert("a/lib.rs:20".into(), item.clone());
        let container = Some("a/lib.rs:20".into());
        let item = Item {
            marker: None,
            vis: Vis::In(root.clone()),
            container,
            in_normal_build: true,
            always_used: false,
            inherited: true,
            ..item
        };
        facts.items.insert("a/lib.rs:40".into(), item);
        let strukt = Struct {
            vis: Vis::In(root.clone()),
            head_lines: (3, 3),
            has_methods: true,
            fields: ["a/lib.rs:40".to_string()].into(),
            hidden_types: ["a/lib.rs:40".to_string()].into(),
        };
        facts.structs.insert("a/lib.rs:20".into(), strukt);
        let (item, module) = ("a/lib.rs:20".to_string(), root.clone());
        facts.uses.insert(Use {
            item: item.clone(),
            module: module.clone(),
            reads: true,
            counts: true,
            in_test_build: false,
        });
        facts.uses.insert(Use {
            item,
            module,
            reads: false,
            counts: false,
            in_test_build: true,
        });
        let from = Some("a/lib.rs:40".into());
        let at_least = Vis::In(root.clone());
        facts.bounds.insert(Bound {
            item: "a/lib.rs:20".into(),
            at_least,
            from,
        });
        facts.bounds.insert(Bound {
            item: "a/lib.rs:20".into(),
            at_least: Vis::Public,
            from: None,
        });
        let krate = Crate {
            dir: "a".into(),
            library: true,
            unseen: ["g".to_string(), "h".to_string()].into(),
            external: ["f".to_string()].into(),
        };
        facts.crates.insert(root.clone(), krate);
        let krate = Crate {
            dir: String::new(),
            library: false,
            ..Crate::default()
        };
        facts.crates.insert("main.rs:crate".into(), krate);
        facts.files.insert("a/lib.rs".into());

        let dir = std::env::temp_dir().join(format!("turso-visibility-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("a.facts");
        facts.write(&path).unwrap();
        assert_eq!(Facts::read(&path), Some(facts));
        std::fs::write(&path, "turso-visibility facts 0\n").unwrap();
        assert_eq!(Facts::read(&path), None);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn merges_the_flags_of_an_item_from_two_builds() {
        let item = Item {
            desc: "function `f`".into(),
            names: vec!["f".into()],
            home: "a/lib.rs:crate".into(),
            vis: Vis::Public,
            file: "a/lib.rs".into(),
            vis_bytes: (0, 3),
            head_lines: (1, 1),
            marker: None,
            container: None,
            reachable: false,
            in_normal_build: true,
            always_used: false,
            inherited: false,
        };
        let mut facts = Facts::default();
        facts.items.insert("a/lib.rs:7".into(), item.clone());
        let mut test_build = Facts::default();
        let test_item = Item {
            reachable: true,
            in_normal_build: false,
            always_used: true,
            ..item.clone()
        };
        test_build.items.insert("a/lib.rs:7".into(), test_item);
        facts.merge(test_build);
        assert_eq!(
            facts.items["a/lib.rs:7"],
            Item {
                reachable: true,
                always_used: true,
                ..item
            }
        );
    }

    #[test]
    fn merges_a_struct_from_two_builds() {
        let keys =
            |keys: &[&str]| -> BTreeSet<Key> { keys.iter().map(|key| key.to_string()).collect() };
        let lib = Struct {
            vis: Vis::Public,
            head_lines: (1, 1),
            has_methods: false,
            fields: keys(&["a/lib.rs:20"]),
            hidden_types: keys(&[]),
        };
        let mut facts = Facts::default();
        facts.structs.insert("a/lib.rs:7".into(), lib.clone());
        // Only the test build has a field and an `impl` block with `cfg(test)`.
        let test = Struct {
            has_methods: true,
            fields: keys(&["a/lib.rs:20", "a/lib.rs:30"]),
            hidden_types: keys(&["a/lib.rs:30"]),
            ..lib.clone()
        };
        let mut test_build = Facts::default();
        test_build.structs.insert("a/lib.rs:7".into(), test.clone());
        facts.merge(test_build);
        assert_eq!(facts.structs["a/lib.rs:7"], test);
    }

    #[test]
    fn merges_a_crate_from_two_builds() {
        let lib = Crate {
            dir: "a".into(),
            library: true,
            unseen: ["f".to_string()].into(),
            external: ["d".to_string()].into(),
        };
        let mut facts = Facts::default();
        facts.crates.insert("a/lib.rs:crate".into(), lib);
        // The test build of a library is not a library, and it has other code
        // with `cfg`.
        let test = Crate {
            dir: "a".into(),
            library: false,
            unseen: ["g".to_string()].into(),
            external: Default::default(),
        };
        let mut test_build = Facts::default();
        test_build.crates.insert("a/lib.rs:crate".into(), test);
        facts.merge(test_build);
        let expected = Crate {
            dir: "a".into(),
            library: true,
            unseen: ["f".to_string(), "g".to_string()].into(),
            external: ["d".to_string()].into(),
        };
        assert_eq!(facts.crates["a/lib.rs:crate"], expected);
    }
}
