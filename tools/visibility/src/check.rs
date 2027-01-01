//! Finds the lowest visibility of each changed item.
//!
//! An item must be visible in each module that uses it. A use from another
//! crate needs `pub`. The bounds from the signatures of other items and from
//! re-exports can make the needed visibility wider. Thus the lowest
//! visibility is the visibility of the deepest module that contains the item
//! and all of these modules.
//!
//! The `dead_code` lint of `rustc` does not report an item that other crates
//! can reach. If code outside tests does not use such an item, a lower
//! visibility makes `rustc` report it. Thus the tool does not lower the
//! visibility of the item, or of the containers and modules that make it
//! reachable. This is also true for the variants, the fields of variants and
//! the methods of traits, which have the visibility of their container.
//!
//! The struct rule gives the visibility of the fields of a struct, and not
//! their uses. The fields of a struct that has methods are private: only the
//! methods read and change the state of the struct. The fields of a struct
//! that has no methods have the visibility of the struct: the struct is only
//! data. A field with `keep_visibility` is the exception.
//!
//! The builds do not compile all code: for example code for other platforms,
//! doctests, exported macros, and packages that the cargo arguments exclude.
//! The tool knows only the names in this code. It does not report an item
//! that this code can use, and it keeps the visibility of the holders of the
//! item.

use std::collections::{BTreeMap, BTreeSet};

use crate::diff::Changed;
use crate::facts::{Bound, Facts, Item, Key, Module, Struct, Vis};

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Finding {
    /// The item can have a lower visibility: `new`, which is empty for a
    /// private item.
    Narrow { item: Key, new: String },
    /// The item has more visibility than its uses need, but with a lower
    /// visibility, `rustc` reports it as unused.
    Unused { item: Key, usage: Usage },
    /// The item has `keep_visibility`, but it has the visibility `needed`
    /// also without the attribute. `needed` is empty for a private field.
    /// `struct_rule` is true if the struct rule gives this visibility, and
    /// false if the uses of the item need it.
    UnusedMarker {
        item: Key,
        needed: String,
        struct_rule: bool,
    },
    /// The field is not private, but its struct has methods. Code in other
    /// modules uses the field, so the tool cannot make it private.
    Private { item: Key },
    /// The struct of the field has no methods, but the field does not have
    /// the visibility of the struct: `new`, which is empty for a private
    /// struct. `fixable` is false if a type of the field has less visibility
    /// than the struct.
    LikeStruct {
        item: Key,
        new: String,
        fixable: bool,
    },
}

impl Finding {
    pub(crate) fn item(&self) -> &Key {
        let (Finding::Narrow { item, .. }
        | Finding::Unused { item, .. }
        | Finding::UnusedMarker { item, .. }
        | Finding::Private { item }
        | Finding::LikeStruct { item, .. }) = self;
        item
    }

    /// Returns true if only the struct rule gives the finding. The lowest
    /// visibility that the uses need does not give it.
    pub(crate) fn is_struct_rule(&self) -> bool {
        match self {
            Finding::Private { .. } | Finding::LikeStruct { .. } => true,
            Finding::UnusedMarker { struct_rule, .. } => *struct_rule,
            Finding::Narrow { .. } | Finding::Unused { .. } => false,
        }
    }
}

/// How much the code uses an item, for the `dead_code` lint of `rustc`. Each
/// variant is more use than the variants above it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Usage {
    /// No code uses the item.
    None,
    /// Code writes the field, but does not read it.
    Written,
    /// Only tests use the item.
    Tests,
    /// `rustc` counts a use of the item.
    Used,
}

/// Finds the changed items that have more visibility than their uses need, the
/// changed fields that break the struct rule, and the changed `keep_visibility`
/// attributes that have no effect.
pub(crate) fn find(facts: &Facts, changed: &Changed) -> Vec<Finding> {
    let tree = Tree {
        modules: &facts.modules,
    };
    let usages = usages(facts, &tree);
    let unknown = unknown_items(facts, &tree);
    let structs = structs_of_fields(facts);
    // The tool does not change the visibility of an item that has the
    // visibility of its container. A change to the declaration of a struct
    // can change the visibility that its fields must have.
    let changed: BTreeMap<&Key, &Item> = facts
        .items
        .iter()
        .filter(|(key, item)| {
            let struct_changed = structs
                .get(key)
                .is_some_and(|(_, strukt)| changed.touches(&item.file, strukt.head_lines));
            !item.inherited && (is_changed(item, changed) || struct_changed)
        })
        .collect();
    let used = used_visibilities(facts, &tree, &changed);
    // The tool lowers the visibility of an item only if `rustc` counts a use
    // of the item. It lowers the visibility of a field of a struct only to
    // private, and only if the struct has methods.
    let narrowed: BTreeSet<&Key> = changed
        .iter()
        .filter(|(&key, item)| {
            item.marker.is_none()
                && !unknown.contains(key)
                && usages[key] == Usage::Used
                && structs.get(key).is_none_or(|(_, strukt)| {
                    strukt.has_methods && used[key] == Vis::In(item.home.clone())
                })
        })
        .map(|(&key, _)| key)
        .collect();
    let holders = holder_bounds(facts, &tree, &usages, &unknown);
    let needed = needed_visibilities(facts, &tree, used, &narrowed, &holders);
    let mut findings = Vec::new();
    for (&key, item) in &changed {
        let lowest = Lowest {
            needed: &needed[key],
            unknown: unknown.contains(key),
            narrowed: narrowed.contains(key),
            usage: usages[key],
        };
        let finding = match structs.get(key) {
            Some(&(struct_key, strukt)) => {
                // The fields get the visibility that the tool gives to the
                // struct.
                let struct_vis = match needed.get(struct_key) {
                    Some(needed)
                        if narrowed.contains(struct_key)
                            && tree.is_narrower(needed, &strukt.vis) =>
                    {
                        needed
                    }
                    _ => &strukt.vis,
                };
                field_finding(&tree, key, item, strukt, struct_vis, &lowest)
            }
            None => item_finding(&tree, key, item, &lowest),
        };
        findings.extend(finding);
    }
    // In the order of the source.
    findings.sort_by_key(|finding| {
        let item = &facts.items[finding.item()];
        (item.file.clone(), item.vis_bytes.0)
    });
    findings
}

/// What the lowest-visibility rule knows about a changed item.
struct Lowest<'a> {
    /// The visibility that the uses and the bounds of the item need.
    needed: &'a Vis,
    /// True if code that the builds do not compile can use the item.
    unknown: bool,
    /// True if the tool can lower the visibility of the item.
    narrowed: bool,
    usage: Usage,
}

/// The finding for a field of a struct. `struct_vis` is the visibility of the
/// struct after the changes of the tool.
fn field_finding(
    tree: &Tree<'_>,
    key: &Key,
    item: &Item,
    strukt: &Struct,
    struct_vis: &Vis,
    lowest: &Lowest<'_>,
) -> Option<Finding> {
    let private = Vis::In(item.home.clone());
    let wanted = if strukt.has_methods {
        &private
    } else {
        struct_vis
    };
    let item_key = key.clone();
    if item.vis == *wanted {
        let needed = tree.text(&item.home, wanted);
        return item.marker.as_ref().map(|_| Finding::UnusedMarker {
            item: item_key,
            needed,
            struct_rule: true,
        });
    }
    if item.marker.is_some() {
        return None;
    }
    if !strukt.has_methods {
        // A lower visibility of the field does not change its reach, because
        // the struct limits the reach.
        let fixable = tree.is_narrower(wanted, &item.vis) || !strukt.hidden_types.contains(key);
        let new = tree.text(&item.home, wanted);
        return Some(Finding::LikeStruct {
            item: item_key,
            new,
            fixable,
        });
    }
    // Only uses give a visibility to a field, so `needed` has all code that
    // the builds compile.
    if *lowest.needed == private && !lowest.unknown {
        return item_finding(tree, key, item, lowest);
    }
    Some(Finding::Private { item: item_key })
}

/// The finding for an item that needs the lowest visibility of its uses.
fn item_finding(tree: &Tree<'_>, key: &Key, item: &Item, lowest: &Lowest<'_>) -> Option<Finding> {
    let narrower = tree.is_narrower(lowest.needed, &item.vis);
    let item_key = key.clone();
    match (&item.marker, narrower) {
        (Some(_), false) => {
            let needed = tree.text(&item.home, &item.vis);
            Some(Finding::UnusedMarker {
                item: item_key,
                needed,
                struct_rule: false,
            })
        }
        (None, true) if lowest.unknown => None,
        (None, true) if lowest.narrowed => {
            let new = tree.text(&item.home, lowest.needed);
            Some(Finding::Narrow {
                item: item_key,
                new,
            })
        }
        (None, true) => Some(Finding::Unused {
            item: item_key,
            usage: lowest.usage,
        }),
        (Some(_), true) | (None, false) => None,
    }
}

/// The struct of each field that the struct rule checks, with the key of the
/// struct.
fn structs_of_fields(facts: &Facts) -> BTreeMap<&Key, (&Key, &Struct)> {
    let mut structs = BTreeMap::new();
    for (key, strukt) in &facts.structs {
        for field in &strukt.fields {
            structs.insert(field, (key, strukt));
        }
    }
    structs
}

/// The usage of each item. A use in a test of the crate does not count if a
/// build without `cfg(test)` also has the item: in that build, `rustc` reports
/// the item.
fn usages<'a>(facts: &'a Facts, tree: &Tree<'_>) -> BTreeMap<&'a Key, Usage> {
    // `rustc` does not report modules.
    let mut usages: BTreeMap<&Key, Usage> = facts
        .items
        .iter()
        .map(|(key, item)| {
            let used = item.always_used || facts.modules.contains_key(key);
            (key, if used { Usage::Used } else { Usage::None })
        })
        .collect();
    for u in &facts.uses {
        let (Some(item), Some(usage)) = (facts.items.get(&u.item), usages.get_mut(&u.item)) else {
            continue;
        };
        let same_crate = tree.root(&u.module) == tree.root(&item.home);
        let this = if !u.counts {
            Usage::None
        } else if !u.reads {
            Usage::Written
        } else if u.in_test_build && item.in_normal_build && same_crate {
            Usage::Tests
        } else {
            Usage::Used
        };
        *usage = (*usage).max(this);
    }
    usages
}

/// The items that code which the builds do not compile can use. Such code of
/// a crate can use the items of the crate. It can also use the items that
/// other crates reach in the libraries of its package and of the packages that
/// its package depends on. Doctests and exported macros are code of other
/// crates.
fn unknown_items<'a>(facts: &'a Facts, tree: &Tree<'_>) -> BTreeSet<&'a Key> {
    // The names in such code that can use a library from other crates, by the
    // package of the library.
    let mut outside: BTreeMap<&str, BTreeSet<&String>> = BTreeMap::new();
    for krate in facts.crates.values() {
        let packages = facts.packages.get(&krate.dir).into_iter().flatten();
        for package in packages.chain([&krate.dir]) {
            let names = krate.unseen.iter().chain(&krate.external);
            outside.entry(package).or_default().extend(names);
        }
    }
    let unknown = |item: &Item| {
        let Some(krate) = facts.crates.get(tree.root(&item.home)) else {
            return false;
        };
        let outside = outside
            .get(krate.dir.as_str())
            .filter(|_| krate.library && item.reachable);
        item.names.iter().any(|name| {
            krate.unseen.contains(name) || outside.is_some_and(|outside| outside.contains(name))
        })
    };
    facts
        .items
        .iter()
        .filter(|(_, item)| unknown(item))
        .map(|(key, _)| key)
        .collect()
}

/// The bounds from items to their holders: the container of the item, and the
/// modules that contain it. An item is reachable only where its holders are
/// visible.
///
/// An item with `keep_visibility` needs its visibility, so its holders need
/// this visibility too. So does an item that code which the builds do not
/// compile can use. Other crates must keep the reach of an item that `rustc`
/// does not count as used, or `rustc` reports it.
fn holder_bounds(
    facts: &Facts,
    tree: &Tree<'_>,
    usages: &BTreeMap<&Key, Usage>,
    unknown: &BTreeSet<&Key>,
) -> BTreeSet<Bound> {
    let mut bounds = BTreeSet::new();
    for (key, item) in &facts.items {
        // The path of a `pub use` is a use too, so a re-exported item does not
        // need its holders.
        let at_least = if item.marker.is_some() || unknown.contains(key) {
            item.vis.clone()
        } else if item.reachable && usages[key] != Usage::Used {
            Vis::Public
        } else {
            continue;
        };
        let mut home = &item.home;
        if let Some(container) = &item.container {
            bounds.insert(Bound {
                item: container.clone(),
                at_least: at_least.clone(),
                from: None,
            });
            home = facts
                .items
                .get(container)
                .map_or(home, |container| &container.home);
        }
        for module in tree.ancestors(home) {
            bounds.insert(Bound {
                item: module.clone(),
                at_least: at_least.clone(),
                from: None,
            });
        }
    }
    bounds
}

/// Returns true if the branch changed the declaration of the item, or its
/// `keep_visibility` attribute.
fn is_changed(item: &Item, changed: &Changed) -> bool {
    changed.touches(&item.file, item.head_lines)
        || item
            .marker
            .as_ref()
            .is_some_and(|marker| changed.touches(&item.file, marker.lines))
}

/// The visibility that the uses of each changed item need.
fn used_visibilities<'a>(
    facts: &Facts,
    tree: &Tree<'_>,
    changed: &BTreeMap<&'a Key, &'a Item>,
) -> BTreeMap<&'a Key, Vis> {
    let mut used: BTreeMap<&Key, Vis> = changed
        .iter()
        .map(|(&key, item)| (key, Vis::In(item.home.clone())))
        .collect();
    for u in &facts.uses {
        if let Some(vis) = used.get_mut(&u.item) {
            *vis = tree.wider(vis, &Vis::In(u.module.clone()));
        }
    }
    used
}

/// The visibility that each changed item needs: the visibility that its uses
/// need, `used`, made wider by the bounds. A bound from the signature of an
/// item that the tool narrows depends on the new visibility of that item.
fn needed_visibilities<'a>(
    facts: &Facts,
    tree: &Tree<'_>,
    used: BTreeMap<&'a Key, Vis>,
    narrowed: &BTreeSet<&Key>,
    holders: &BTreeSet<Bound>,
) -> BTreeMap<&'a Key, Vis> {
    let mut needed = used;
    // Visibilities only become wider, so this loop ends.
    loop {
        let mut again = false;
        for bound in facts.bounds.iter().chain(holders) {
            if !needed.contains_key(&bound.item) {
                continue;
            }
            let mut at_least = bound.at_least.clone();
            let from = bound.from.as_ref().filter(|from| narrowed.contains(from));
            if let Some(from_needed) = from.and_then(|from| needed.get(from)) {
                at_least = tree.narrower(&at_least, from_needed);
            }
            let current = needed
                .get_mut(&bound.item)
                .expect("the item has a needed visibility");
            let wider = tree.wider(current, &at_least);
            if &wider != current {
                *current = wider;
                again = true;
            }
        }
        if !again {
            return needed;
        }
    }
}

/// The module tree of all crates.
struct Tree<'a> {
    modules: &'a BTreeMap<Key, Module>,
}

impl Tree<'_> {
    /// The crate root of a module.
    fn root<'k>(&'k self, module: &'k Key) -> &'k Key {
        self.ancestors(module)
            .pop()
            .expect("a module is its own first ancestor")
    }

    /// The visibility that includes both visibilities. Modules in different
    /// crates need `pub`.
    fn wider(&self, a: &Vis, b: &Vis) -> Vis {
        let (Vis::In(a), Vis::In(b)) = (a, b) else {
            return Vis::Public;
        };
        let a_ancestors = self.ancestors(a);
        match self
            .ancestors(b)
            .into_iter()
            .find(|m| a_ancestors.contains(m))
        {
            Some(common) => Vis::In(common.clone()),
            None => Vis::Public,
        }
    }

    /// The smaller of two visibilities of one item. One of them includes the
    /// other, because both include the module of the item.
    fn narrower(&self, a: &Vis, b: &Vis) -> Vis {
        match (a, b) {
            (Vis::Public, other) | (other, Vis::Public) => other.clone(),
            (Vis::In(x), Vis::In(y)) if self.is_ancestor(x, y) => b.clone(),
            _ => a.clone(),
        }
    }

    /// Returns true if `needed` is smaller than `current`.
    fn is_narrower(&self, needed: &Vis, current: &Vis) -> bool {
        match (needed, current) {
            (Vis::Public, _) => false,
            (Vis::In(_), Vis::Public) => true,
            (Vis::In(needed), Vis::In(current)) => {
                needed != current && self.is_ancestor(current, needed)
            }
        }
    }

    /// The source text for a visibility of an item in the module `home`.
    fn text(&self, home: &Key, vis: &Vis) -> String {
        let Vis::In(module) = vis else {
            return "pub".to_string();
        };
        let parent = self.modules.get(module).and_then(|m| m.parent.as_ref());
        if module == home {
            String::new()
        } else if parent.is_none() {
            "pub(crate)".to_string()
        } else if self.modules.get(home).and_then(|m| m.parent.as_ref()) == Some(module) {
            "pub(super)".to_string()
        } else {
            let mut names: Vec<&str> = self
                .ancestors(module)
                .iter()
                .map(|m| self.modules[*m].name.as_str())
                .collect();
            names.pop();
            names.reverse();
            format!("pub(in crate::{})", names.join("::"))
        }
    }

    fn is_ancestor(&self, ancestor: &Key, module: &Key) -> bool {
        self.ancestors(module).contains(&ancestor)
    }

    /// The module and its ancestors, up to the crate root. An unknown module
    /// has no ancestors.
    fn ancestors<'k>(&'k self, module: &'k Key) -> Vec<&'k Key> {
        let mut out = vec![module];
        let mut current = module;
        while let Some(parent) = self.modules.get(current).and_then(|m| m.parent.as_ref()) {
            assert!(
                !out.contains(&parent),
                "the module tree has a cycle at {parent}"
            );
            out.push(parent);
            current = parent;
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::facts::{Crate, Marker, Struct, Use};

    /// A crate `a` with the modules `a::m` and `a::m::n`, and a crate `b`.
    fn facts() -> Facts {
        let mut facts = Facts::default();
        let modules = [
            ("a", None, "crate"),
            ("a::m", Some("a"), "m"),
            ("a::m::n", Some("a::m"), "n"),
            ("b", None, "crate"),
        ];
        for (key, parent, name) in modules {
            let module = Module {
                parent: parent.map(str::to_string),
                name: name.to_string(),
            };
            facts.modules.insert(key.to_string(), module);
        }
        facts
    }

    /// Adds an item that other crates cannot reach.
    fn add_item(facts: &mut Facts, key: &str, home: &str, vis: Vis, line: usize) {
        let item = Item {
            desc: format!("function `{key}`"),
            names: vec![key.to_string()],
            home: home.to_string(),
            vis,
            file: "a.rs".to_string(),
            vis_bytes: (0, 3),
            head_lines: (line, line),
            marker: None,
            container: None,
            reachable: false,
            in_normal_build: true,
            always_used: false,
            inherited: false,
        };
        facts.items.insert(key.to_string(), item);
    }

    /// Adds a use that reads the item, in a build without `cfg(test)`.
    fn add_use(facts: &mut Facts, item: &str, module: &str) {
        add_use_in(facts, item, module, true, false);
    }

    /// Adds a use that `rustc` counts.
    fn add_use_in(facts: &mut Facts, item: &str, module: &str, reads: bool, in_test_build: bool) {
        let (item, module) = (item.to_string(), module.to_string());
        facts.uses.insert(Use {
            item,
            module,
            reads,
            counts: true,
            in_test_build,
        });
    }

    /// Adds a use that `rustc` does not count, such as a path in a pattern.
    fn add_uncounted_use(facts: &mut Facts, item: &str, module: &str) {
        let (item, module) = (item.to_string(), module.to_string());
        facts.uses.insert(Use {
            item,
            module,
            reads: true,
            counts: false,
            in_test_build: false,
        });
    }

    fn in_(module: &str) -> Vis {
        Vis::In(module.to_string())
    }

    fn narrow(item: &str, new: &str) -> Finding {
        Finding::Narrow {
            item: item.to_string(),
            new: new.to_string(),
        }
    }

    fn unused(item: &str, usage: Usage) -> Finding {
        Finding::Unused {
            item: item.to_string(),
            usage,
        }
    }

    /// Adds a struct in the module `a::m` at line 1, and its fields. A field
    /// has the visibility `vis`, and code in the module `module` reads it.
    fn add_struct(
        facts: &mut Facts,
        key: &str,
        vis: Vis,
        has_methods: bool,
        fields: &[(&str, Vis, &str)],
    ) {
        for (field, field_vis, module) in fields {
            add_item(facts, field, "a::m", field_vis.clone(), 2);
            facts.items.get_mut(*field).unwrap().container = Some(key.to_string());
            add_use(facts, field, module);
        }
        let strukt = Struct {
            vis,
            head_lines: (1, 1),
            has_methods,
            fields: fields.iter().map(|(field, ..)| field.to_string()).collect(),
            hidden_types: BTreeSet::new(),
        };
        facts.structs.insert(key.to_string(), strukt);
    }

    fn add_marker(facts: &mut Facts, item: &str) {
        facts.items.get_mut(item).unwrap().marker = Some(Marker {
            bytes: (0, 1),
            lines: (900, 900),
        });
    }

    fn private(item: &str) -> Finding {
        Finding::Private {
            item: item.to_string(),
        }
    }

    fn like_struct(item: &str, new: &str, fixable: bool) -> Finding {
        Finding::LikeStruct {
            item: item.to_string(),
            new: new.to_string(),
            fixable,
        }
    }

    fn all_lines() -> Changed {
        let mut changed = Changed::default();
        changed.add("a.rs", (1, 1000));
        changed
    }

    #[test]
    fn finds_the_deepest_module_of_all_uses() {
        let mut facts = facts();
        add_item(&mut facts, "private", "a::m::n", Vis::Public, 1);
        add_use(&mut facts, "private", "a::m::n");
        add_item(&mut facts, "super", "a::m::n", Vis::Public, 2);
        add_use(&mut facts, "super", "a::m");
        add_item(&mut facts, "crate", "a::m::n", Vis::Public, 3);
        add_use(&mut facts, "crate", "a");
        add_use(&mut facts, "crate", "a::m");
        add_item(&mut facts, "in", "a::m::n", in_("a"), 4);
        add_use(&mut facts, "in", "a::m::n");
        add_item(&mut facts, "in-use", "a::m::n", Vis::Public, 4);
        add_use(&mut facts, "in-use", "a::m");
        add_item(&mut facts, "other crate", "a::m", Vis::Public, 6);
        add_use(&mut facts, "other crate", "b");
        add_item(&mut facts, "same", "a::m", in_("a::m"), 7);
        add_use(&mut facts, "same", "a::m");
        add_item(&mut facts, "unchanged", "a::m", Vis::Public, 2000);
        add_use(&mut facts, "unchanged", "a::m");
        let findings = find(&facts, &all_lines());
        let expected = vec![
            narrow("crate", "pub(crate)"),
            narrow("in", ""),
            narrow("in-use", "pub(super)"),
            narrow("private", ""),
            narrow("super", "pub(super)"),
        ];
        assert_eq!(findings, expected);
    }

    #[test]
    fn writes_pub_in_for_a_module_above_the_parent() {
        let mut facts = facts();
        facts.modules.insert(
            "a::m::n::o".into(),
            Module {
                parent: Some("a::m::n".into()),
                name: "o".into(),
            },
        );
        add_item(&mut facts, "x", "a::m::n::o", Vis::Public, 1);
        add_use(&mut facts, "x", "a::m");
        assert_eq!(
            find(&facts, &all_lines()),
            vec![narrow("x", "pub(in crate::m)")]
        );
    }

    #[test]
    fn bounds_make_the_visibility_wider() {
        let mut facts = facts();
        // `t` is a type in the signature of `f`, which is reachable as `pub`.
        add_item(&mut facts, "t", "a::m", Vis::Public, 1);
        facts.bounds.insert(Bound {
            item: "t".into(),
            at_least: Vis::Public,
            from: Some("f".into()),
        });
        // `u` is a type in the signature of `g`, and `g` becomes private.
        add_item(&mut facts, "u", "a::m::n", Vis::Public, 2);
        add_item(&mut facts, "g", "a::m::n", Vis::Public, 3);
        let bound = Bound {
            item: "u".into(),
            at_least: Vis::Public,
            from: Some("g".into()),
        };
        facts.bounds.insert(bound);
        // `v` is re-exported with `pub(crate) use`.
        add_item(&mut facts, "v", "a::m", Vis::Public, 4);
        facts.bounds.insert(Bound {
            item: "v".into(),
            at_least: in_("a"),
            from: None,
        });
        for (item, module) in [
            ("t", "a::m"),
            ("u", "a::m::n"),
            ("g", "a::m::n"),
            ("v", "a"),
        ] {
            add_use(&mut facts, item, module);
        }
        let findings = find(&facts, &all_lines());
        let expected = vec![narrow("g", ""), narrow("u", ""), narrow("v", "pub(crate)")];
        assert_eq!(findings, expected);
    }

    #[test]
    fn reports_markers_that_have_no_effect() {
        let mut facts = facts();
        add_item(&mut facts, "kept", "a::m", Vis::Public, 1);
        add_item(&mut facts, "needed", "a::m", Vis::Public, 2);
        add_use(&mut facts, "needed", "b");
        for key in ["kept", "needed"] {
            let marker = Some(Marker {
                bytes: (0, 1),
                lines: (900, 900),
            });
            facts.items.get_mut(key).unwrap().marker = marker;
        }
        let expected = vec![Finding::UnusedMarker {
            item: "needed".into(),
            needed: "pub".into(),
            struct_rule: false,
        }];
        assert_eq!(find(&facts, &all_lines()), expected);
        // A change to the marker line alone also checks the item.
        let mut changed = Changed::default();
        changed.add("a.rs", (900, 900));
        assert_eq!(find(&facts, &changed), expected);
    }

    #[test]
    fn reports_the_items_that_rustc_would_report_as_unused() {
        let mut facts = facts();
        add_item(&mut facts, "no uses", "a::m", Vis::Public, 1);
        add_item(&mut facts, "tested", "a::m", Vis::Public, 2);
        add_use_in(&mut facts, "tested", "a", true, true);
        // Only a build with `cfg(test)` has this item.
        add_item(&mut facts, "test helper", "a::m", Vis::Public, 3);
        facts.items.get_mut("test helper").unwrap().in_normal_build = false;
        add_use_in(&mut facts, "test helper", "a", true, true);
        add_item(&mut facts, "tested by b", "a::m", Vis::Public, 4);
        add_use_in(&mut facts, "tested by b", "b", true, true);
        add_item(&mut facts, "field", "a::m", Vis::Public, 5);
        add_use_in(&mut facts, "field", "a", false, false);
        // For example a function with `#[no_mangle]`.
        add_item(&mut facts, "exported", "a::m", Vis::Public, 6);
        facts.items.get_mut("exported").unwrap().always_used = true;
        add_item(&mut facts, "pattern", "a::m", Vis::Public, 7);
        add_uncounted_use(&mut facts, "pattern", "a");
        let findings = find(&facts, &all_lines());
        let expected = vec![
            narrow("exported", ""),
            unused("field", Usage::Written),
            unused("no uses", Usage::None),
            unused("pattern", Usage::None),
            narrow("test helper", "pub(crate)"),
            unused("tested", Usage::Tests),
        ];
        assert_eq!(findings, expected);
    }

    #[test]
    fn keeps_the_containers_of_members_that_have_no_use() {
        let mut facts = facts();
        add_item(&mut facts, "e", "a::m", Vis::Public, 1);
        add_use(&mut facts, "e", "a");
        // A variant of `e`. Only a pattern uses it.
        add_item(&mut facts, "v", "a::m", Vis::Public, 2);
        let variant = facts.items.get_mut("v").unwrap();
        variant.container = Some("e".into());
        variant.reachable = true;
        variant.inherited = true;
        add_uncounted_use(&mut facts, "v", "a");
        // With a lower visibility of `e`, `rustc` reports `v`. The tool does
        // not report `v`, because `v` has the visibility of `e`.
        assert_eq!(find(&facts, &all_lines()), vec![]);
        add_use(&mut facts, "v", "a");
        assert_eq!(find(&facts, &all_lines()), vec![narrow("e", "pub(crate)")]);
    }

    #[test]
    fn keeps_the_holders_of_reachable_items_that_have_no_use() {
        let mut facts = facts();
        // The modules `a::m` and `a::m::n` are items too.
        add_item(&mut facts, "a::m", "a", Vis::Public, 1);
        add_item(&mut facts, "a::m::n", "a::m", Vis::Public, 2);
        add_item(&mut facts, "s", "a::m::n", Vis::Public, 3);
        for item in ["a::m", "a::m::n", "s"] {
            add_use(&mut facts, item, "a");
        }
        let lowered = vec![
            narrow("a::m", ""),
            narrow("a::m::n", "pub(crate)"),
            narrow("s", "pub(crate)"),
        ];
        assert_eq!(find(&facts, &all_lines()), lowered);

        // Other crates reach the field `f` of `s`, but no code reads it.
        add_item(&mut facts, "f", "a::m::n", Vis::Public, 2000);
        let field = facts.items.get_mut("f").unwrap();
        field.container = Some("s".into());
        field.reachable = true;
        add_use_in(&mut facts, "f", "a", false, false);
        assert_eq!(find(&facts, &all_lines()), vec![]);
        // A use of the field removes the need.
        add_use(&mut facts, "f", "a");
        assert_eq!(find(&facts, &all_lines()), lowered);
    }

    #[test]
    fn keeps_the_holders_of_items_with_keep_visibility() {
        let mut facts = facts();
        add_item(&mut facts, "a::m", "a", Vis::Public, 1);
        add_item(&mut facts, "a::m::n", "a::m", Vis::Public, 2);
        for module in ["a::m", "a::m::n"] {
            add_use(&mut facts, module, "a");
        }
        add_item(&mut facts, "kept", "a::m::n", in_("a"), 2000);
        facts.items.get_mut("kept").unwrap().marker = Some(Marker {
            bytes: (0, 1),
            lines: (1999, 1999),
        });
        // `kept` must stay visible in the crate, so `a::m::n` must too.
        assert_eq!(
            find(&facts, &all_lines()),
            vec![narrow("a::m", ""), narrow("a::m::n", "pub(crate)")]
        );
        facts.items.get_mut("kept").unwrap().vis = Vis::Public;
        assert_eq!(find(&facts, &all_lines()), vec![]);
    }

    #[test]
    fn makes_the_fields_of_a_struct_with_methods_private() {
        let mut facts = facts();
        let fields = [
            ("crate", in_("a"), "a"),
            ("deep", Vis::Public, "a::m::n"),
            ("kept", Vis::Public, "b"),
            ("kept private", in_("a::m"), "a::m"),
            ("local", Vis::Public, "a::m"),
            ("other crate", Vis::Public, "b"),
            ("private", in_("a::m"), "a::m"),
            ("unseen", Vis::Public, "a::m"),
        ];
        add_struct(&mut facts, "s", Vis::Public, true, &fields);
        add_marker(&mut facts, "kept");
        add_marker(&mut facts, "kept private");
        // Code only writes this field.
        add_item(&mut facts, "written", "a::m", Vis::Public, 2);
        facts.items.get_mut("written").unwrap().container = Some("s".into());
        add_use_in(&mut facts, "written", "a::m", false, false);
        let strukt = facts.structs.get_mut("s").unwrap();
        strukt.fields.insert("written".into());
        // Code that the builds do not compile can use this field in an other
        // module.
        let a = Crate {
            unseen: names(&["unseen"]),
            ..Crate::default()
        };
        facts.crates.insert("a".into(), a);
        let expected = vec![
            private("crate"),
            narrow("deep", ""),
            Finding::UnusedMarker {
                item: "kept private".into(),
                needed: String::new(),
                struct_rule: true,
            },
            narrow("local", ""),
            private("other crate"),
            private("unseen"),
            unused("written", Usage::Written),
        ];
        assert_eq!(find(&facts, &all_lines()), expected);
    }

    #[test]
    fn gives_the_fields_of_a_struct_without_methods_the_visibility_of_the_struct() {
        let mut facts = facts();
        // `rustc` counts a use of each struct that is an item, in a module that
        // needs its visibility.
        add_item(&mut facts, "s", "a::m", Vis::Public, 1);
        add_use(&mut facts, "s", "b");
        let fields = [
            ("s crate", in_("a"), "a"),
            ("s hidden", in_("a::m"), "a::m"),
            ("s kept", in_("a::m"), "a::m"),
            ("s kept pub", Vis::Public, "b"),
            ("s private", in_("a::m"), "a::m"),
            // The uses need less than `pub`.
            ("s pub", Vis::Public, "a::m"),
        ];
        add_struct(&mut facts, "s", Vis::Public, false, &fields);
        let strukt = facts.structs.get_mut("s").unwrap();
        strukt.hidden_types.insert("s hidden".into());
        add_marker(&mut facts, "s kept");
        add_marker(&mut facts, "s kept pub");

        add_item(&mut facts, "t", "a::m", in_("a"), 1);
        add_use(&mut facts, "t", "a");
        let fields = [
            ("t crate", in_("a"), "a::m"),
            ("t private", in_("a::m"), "a::m"),
            ("t pub", Vis::Public, "a"),
        ];
        add_struct(&mut facts, "t", in_("a"), false, &fields);
        // A lower visibility of the field does not change its reach.
        let strukt = facts.structs.get_mut("t").unwrap();
        strukt.hidden_types.insert("t pub".into());

        // A private struct is not an item.
        let fields = [
            ("p private", in_("a::m"), "a::m"),
            ("p pub", Vis::Public, "a::m"),
        ];
        add_struct(&mut facts, "p", in_("a::m"), false, &fields);

        // The tool lowers the visibility of this struct.
        add_item(&mut facts, "u", "a::m", Vis::Public, 1);
        add_use(&mut facts, "u", "a");
        add_struct(
            &mut facts,
            "u",
            Vis::Public,
            false,
            &[("u pub", Vis::Public, "a")],
        );

        let expected = vec![
            like_struct("p pub", "", true),
            like_struct("s crate", "pub", true),
            like_struct("s hidden", "pub", false),
            Finding::UnusedMarker {
                item: "s kept pub".into(),
                needed: "pub".into(),
                struct_rule: true,
            },
            like_struct("s private", "pub", true),
            like_struct("t private", "pub(crate)", true),
            like_struct("t pub", "pub(crate)", true),
            narrow("u", "pub(crate)"),
            like_struct("u pub", "pub(crate)", true),
        ];
        assert_eq!(find(&facts, &all_lines()), expected);
    }

    #[test]
    fn checks_the_fields_of_a_changed_struct() {
        let mut facts = facts();
        add_struct(&mut facts, "s", in_("a::m"), true, &[("f", in_("a"), "a")]);
        let mut changed = Changed::default();
        changed.add("a.rs", (1, 1));
        assert_eq!(find(&facts, &changed), vec![private("f")]);
        // The branch changed no line of the field or of the head of the struct.
        facts.structs.get_mut("s").unwrap().head_lines = (5, 5);
        assert_eq!(find(&facts, &changed), vec![]);
    }

    #[test]
    fn keeps_the_types_of_fields_that_keep_their_visibility() {
        let mut facts = facts();
        add_item(&mut facts, "s", "a::m", Vis::Public, 1);
        add_use(&mut facts, "s", "b");
        // `t` is the type of the field `f`. Only the module of `s` uses `f`
        // and `t`, but `f` keeps the reach of `s`.
        add_struct(
            &mut facts,
            "s",
            Vis::Public,
            false,
            &[("f", Vis::Public, "a::m")],
        );
        add_item(&mut facts, "t", "a::m", Vis::Public, 3);
        add_use(&mut facts, "t", "a::m");
        facts.bounds.insert(Bound {
            item: "t".into(),
            at_least: Vis::Public,
            from: Some("f".into()),
        });
        assert_eq!(find(&facts, &all_lines()), vec![]);
        // The methods make `f` private, so `t` can be private too.
        facts.structs.get_mut("s").unwrap().has_methods = true;
        assert_eq!(
            find(&facts, &all_lines()),
            vec![narrow("f", ""), narrow("t", "")]
        );
    }

    fn names(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    #[test]
    fn skips_the_items_that_unseen_code_can_use() {
        let mut facts = facts();
        let items = [
            ("own", 1),
            ("other", 2),
            ("reached", 3),
            ("doc", 4),
            ("far", 5),
        ];
        for (key, line) in items {
            add_item(&mut facts, key, "a::m", Vis::Public, line);
            add_use(&mut facts, key, "a::m");
        }
        add_item(&mut facts, "unused", "a::m", Vis::Public, 6);
        for key in ["reached", "doc", "far"] {
            facts.items.get_mut(key).unwrap().reachable = true;
        }
        let a = Crate {
            dir: "pa".into(),
            library: true,
            unseen: names(&["own", "unused"]),
            external: names(&["doc"]),
        };
        // The package of `b` depends on the package of `a`, but code of `b`
        // can only use the items of `a` that other crates reach.
        let b = Crate {
            dir: "pb".into(),
            library: false,
            unseen: names(&["other", "reached"]),
            external: BTreeSet::new(),
        };
        // The package of `c` does not depend on the package of `a`.
        let c = Crate {
            dir: "pc".into(),
            library: false,
            unseen: names(&["far"]),
            external: BTreeSet::new(),
        };
        facts.crates = [("a".into(), a), ("b".into(), b), ("c".into(), c)].into();
        facts.packages.insert("pb".into(), names(&["pa"]));
        facts.packages.insert("pc".into(), BTreeSet::new());
        assert_eq!(
            find(&facts, &all_lines()),
            vec![narrow("far", ""), narrow("other", "")]
        );
        // Other crates cannot use a binary.
        facts.crates.get_mut("a").unwrap().library = false;
        assert_eq!(
            find(&facts, &all_lines()),
            vec![
                narrow("doc", ""),
                narrow("far", ""),
                narrow("other", ""),
                narrow("reached", "")
            ]
        );
    }

    #[test]
    fn keeps_the_holders_of_items_that_unseen_code_can_use() {
        let mut facts = facts();
        add_item(&mut facts, "a::m", "a", Vis::Public, 1);
        add_item(&mut facts, "a::m::n", "a::m", Vis::Public, 2);
        for module in ["a::m", "a::m::n"] {
            add_use(&mut facts, module, "a");
        }
        add_item(&mut facts, "f", "a::m::n", Vis::Public, 2000);
        add_use(&mut facts, "f", "a::m::n");
        assert_eq!(
            find(&facts, &all_lines()),
            vec![narrow("a::m", ""), narrow("a::m::n", "pub(crate)")]
        );
        let a = Crate {
            unseen: names(&["f"]),
            ..Crate::default()
        };
        facts.crates.insert("a".into(), a);
        assert_eq!(find(&facts, &all_lines()), vec![]);
    }
}
