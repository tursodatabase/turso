//! The namespaces of a connection: the names that qualify object names in
//! SQL, like `aux` in `aux.t`.
//!
//! Every database has a root namespace with the objects of the database
//! itself. `main` and `temp` name the roots of those databases, ATTACH adds a
//! name for the root of the attached database, and a frontend can add more
//! names for a root, like `public` for main. A name without a namespace is
//! looked up through the connection's search path, an ordered list of
//! namespace names.
//!
//! A database can also store more namespaces, like PostgreSQL schemas. A
//! namespace has an id, and the schema of its database keeps its
//! objects apart from the objects of the other namespaces by that id. On
//! disk, an object of a namespace is stored under a name that starts
//! with `__turso_ns<id>_`, and the namespace exists while its row exists
//! in the table that the catalog of the dialect stores namespaces in, such
//! as `pg_namespace`, so creating and dropping one is
//! DDL of its database: it is part of the transaction, other
//! connections see it when the schema changes, and the schema has the
//! namespaces whenever it is loaded. Only the schema loader and the code
//! that writes schema rows use the mangled names; every lookup uses the
//! namespace id and the name of the object.

use crate::sync::RwLock;
use crate::{turso_assert, MAIN_DB_ID, TEMP_DB_ID};
use rustc_hash::FxHashMap as HashMap;

/// A namespace of a database's schema. Every database has the root
/// namespace, which has the objects of the database itself; a schema can
/// have more namespaces, each with its own objects.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NamespaceId(u32);

impl NamespaceId {
    pub const ROOT: NamespaceId = NamespaceId(0);

    pub const fn new(id: u32) -> Self {
        Self(id)
    }

    pub const fn as_u32(self) -> u32 {
        self.0
    }

    pub const fn is_root(self) -> bool {
        self.0 == 0
    }
}

/// The namespaces that a name without a qualifier is looked up in, in order.
pub(crate) type SearchOrder = smallvec::SmallVec<[NamespaceRef; 1]>;

/// A namespace of one of the connection's databases: the place a name
/// resolves to, where the object is looked up by its name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct NamespaceRef {
    pub database_id: usize,
    pub id: NamespaceId,
}

impl NamespaceRef {
    pub const fn root_of(database_id: usize) -> Self {
        Self {
            database_id,
            id: NamespaceId::ROOT,
        }
    }
}

/// What the mangled names of the objects of a namespace start with,
/// before the namespace's id and an underscore.
pub(crate) const MANGLED_NAME_PREFIX: &str = "__turso_ns";

/// The name that object `name` of namespace `namespace` is stored under in
/// the schema rows of its database.
pub fn mangle_name(namespace: NamespaceId, name: &str) -> String {
    if namespace.is_root() {
        return name.to_string();
    }
    format!("{MANGLED_NAME_PREFIX}{}_{name}", namespace.as_u32())
}

/// The namespace and name of the object whose mangled name is `mangled`:
/// the root namespace and the whole name when the name has no namespace
/// id in front.
///
/// `supports_namespaces` says whether the database supports namespaces at all.
/// When it does not, a name that looks like a mangled name is an ordinary
/// name of the root namespace: SQLite allows such names, and a database
/// made by SQLite may hold them.
pub fn demangle_name(supports_namespaces: bool, mangled: &str) -> (NamespaceId, &str) {
    if !supports_namespaces {
        return (NamespaceId::ROOT, mangled);
    }
    let Some(rest) = mangled.strip_prefix(MANGLED_NAME_PREFIX) else {
        return (NamespaceId::ROOT, mangled);
    };
    let Some((id, name)) = rest.split_once('_') else {
        return (NamespaceId::ROOT, mangled);
    };
    match id.parse::<u32>() {
        Ok(id) if id != 0 => (NamespaceId::new(id), name),
        _ => (NamespaceId::ROOT, mangled),
    }
}

/// Whether `name` starts with the prefix of a mangled name.
pub fn has_mangled_prefix(name: &str) -> bool {
    name.starts_with(MANGLED_NAME_PREFIX)
}

/// Whether the engine stores an object under `name` for its own use or, in
/// a database that supports namespaces, for a namespace, so that a
/// user may not name an object so.
pub(crate) fn is_reserved_object_name(supports_namespaces: bool, name: &str) -> bool {
    crate::schema::RESERVED_TABLE_PREFIXES
        .iter()
        .any(|prefix| name.starts_with(prefix))
        || (supports_namespaces && has_mangled_prefix(name))
}

/// A name that qualifies object names in SQL and the namespace it refers
/// to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Qualifier {
    pub name: String,
    pub target: NamespaceRef,
}

impl Qualifier {
    /// The name of the root namespace of database `database_id`: the
    /// objects of the whole database.
    pub fn database(name: &str, database_id: usize) -> Self {
        Self {
            name: name.to_string(),
            target: NamespaceRef::root_of(database_id),
        }
    }

    /// The name of the namespace stored in the main database under `id`.
    pub fn in_main(name: &str, id: NamespaceId) -> Self {
        Self {
            name: name.to_string(),
            target: NamespaceRef {
                database_id: MAIN_DB_ID,
                id,
            },
        }
    }

    pub fn database_id(&self) -> usize {
        self.target.database_id
    }

    /// Whether the name refers to a whole database rather than to a
    /// namespace inside one.
    pub fn is_database(&self) -> bool {
        self.target.id.is_root()
    }

    /// The name that object `name` of the namespace this qualifier names is
    /// stored under.
    pub fn mangle_name(&self, name: &str) -> String {
        mangle_name(self.target.id, name)
    }
}

/// The qualifiers a connection accepts: each name that may qualify an object
/// name in SQL, with the database or namespace it names.
#[derive(Default)]
pub struct Qualifiers {
    name_to_namespace: RwLock<HashMap<String, Qualifier>>,
}

impl Clone for Qualifiers {
    fn clone(&self) -> Self {
        Qualifiers {
            name_to_namespace: RwLock::new(self.name_to_namespace.read().clone()),
        }
    }
}

impl Qualifiers {
    /// These names together with the namespaces of the main database, with
    /// their ids; a database added here under the same name hides one.
    pub(crate) fn with_namespaces<'a>(
        &self,
        namespaces: impl IntoIterator<Item = (NamespaceId, &'a str)>,
    ) -> Qualifiers {
        let mut name_to_namespace = self.name_to_namespace.read().clone();
        for (id, name) in namespaces {
            name_to_namespace
                .entry(name.to_string())
                .or_insert_with(|| Qualifier::in_main(name, id));
        }
        Qualifiers {
            name_to_namespace: RwLock::new(name_to_namespace),
        }
    }

    /// The namespace called `name`. `name` is normalized.
    pub fn get(&self, name: &str) -> Option<Qualifier> {
        match name {
            "main" => Some(Qualifier::database("main", MAIN_DB_ID)),
            "temp" => Some(Qualifier::database("temp", TEMP_DB_ID)),
            _ => self.name_to_namespace.read().get(name).cloned(),
        }
    }

    /// The database that namespace `name` refers to. `name` is normalized.
    pub(crate) fn database_id(&self, name: &str) -> Option<usize> {
        self.get(name).map(|namespace| namespace.database_id())
    }

    /// The namespace that is the whole of database `database_id`: main,
    /// temp or an attached database.
    pub(crate) fn of_database(&self, database_id: usize) -> Option<Qualifier> {
        match database_id {
            MAIN_DB_ID => Some(Qualifier::database("main", MAIN_DB_ID)),
            TEMP_DB_ID => Some(Qualifier::database("temp", TEMP_DB_ID)),
            _ => self
                .name_to_namespace
                .read()
                .values()
                .find(|namespace| namespace.database_id() == database_id && namespace.is_database())
                .cloned(),
        }
    }

    /// The name of namespace `target`: the database's own name for a root,
    /// else the first name added for the namespace.
    pub(crate) fn name_of(&self, target: NamespaceRef) -> Option<String> {
        if target.id.is_root() {
            return self
                .of_database(target.database_id)
                .map(|namespace| namespace.name);
        }
        let mut names: Vec<&String> = Vec::new();
        let namespaces = self.name_to_namespace.read();
        for (name, namespace) in namespaces.iter() {
            if namespace.target == target {
                names.push(name);
            }
        }
        names.sort();
        names.first().map(|name| name.to_string())
    }

    /// The attached databases, each with its normalized name and the schema
    /// that `schema_of` gives for its database, in the order in which a name
    /// without a database name is searched.
    pub(crate) fn attached_schemas<S>(&self, schema_of: impl Fn(usize) -> S) -> Vec<(String, S)> {
        self.attached_databases()
            .into_iter()
            .map(|namespace| {
                let schema = schema_of(namespace.database_id());
                (namespace.name, schema)
            })
            .collect()
    }

    /// The namespaces of the attached databases: the databases other than
    /// main and temp, ordered by database.
    pub(crate) fn attached_databases(&self) -> Vec<Qualifier> {
        let mut namespaces: Vec<_> = self
            .name_to_namespace
            .read()
            .values()
            .filter(|namespace| {
                namespace.is_database()
                    && namespace.database_id() != MAIN_DB_ID
                    && namespace.database_id() != TEMP_DB_ID
            })
            .cloned()
            .collect();
        namespaces.sort_by(|a, b| (a.database_id(), &a.name).cmp(&(b.database_id(), &b.name)));
        namespaces
    }

    /// Adds `namespace` under its name.
    pub fn add(&self, namespace: Qualifier) {
        let name = namespace.name.clone();
        let previous = self
            .name_to_namespace
            .write()
            .insert(name.clone(), namespace);
        turso_assert!(
            previous.is_none(),
            "namespace name already exists",
            { "name": name }
        );
    }

    /// Removes namespace `name` and returns the database it referred to.
    pub fn remove(&self, name: &str) -> Option<usize> {
        self.name_to_namespace
            .write()
            .remove(name)
            .map(|namespace| namespace.database_id())
    }

    /// The targets of [`Self::search_order`]. Without a search path, this
    /// does not copy the names of the databases, which the order of each
    /// compiled statement does not need. The list keeps one target inline,
    /// because each statement makes one and most connections have only the
    /// main database.
    pub(crate) fn search_order_targets(&self, search_path: Option<&[String]>) -> SearchOrder {
        if search_path.is_some() {
            return self
                .search_order(search_path)
                .into_iter()
                .map(|namespace| namespace.target)
                .collect();
        }
        let mut order: SearchOrder = smallvec::smallvec![NamespaceRef::root_of(MAIN_DB_ID)];
        order.extend(
            self.attached_databases()
                .into_iter()
                .map(|namespace| namespace.target),
        );
        order
    }

    /// The namespaces that a name without a namespace is looked up in, in
    /// order. The first one is where CREATE puts an object whose name has
    /// no namespace. Temp is not in the list: it comes before the list when
    /// the connection has a temp database.
    ///
    /// With no search path the order is main, then the attached databases
    /// by database. With a search path it is the namespaces of the names
    /// that exist, each once: a second name for the same namespace, like
    /// `public` for `main`, is skipped. The names are normalized: the
    /// caller has already lowercased the unquoted ones and kept the quoted
    /// ones as written.
    pub(crate) fn search_order(&self, search_path: Option<&[String]>) -> Vec<Qualifier> {
        let Some(search_path) = search_path else {
            let mut order = vec![Qualifier::database("main", MAIN_DB_ID)];
            order.extend(self.attached_databases());
            return order;
        };
        let mut order: Vec<Qualifier> = Vec::new();
        for name in search_path {
            let Some(namespace) = self.get(name) else {
                continue;
            };
            if namespace.database_id() == TEMP_DB_ID
                || order.iter().any(|seen| seen.target == namespace.target)
            {
                continue;
            }
            order.push(namespace);
        }
        order
    }

    /// [`Self::search_order_targets`], and the root namespace of main, which holds the
    /// dialect's catalog, at the place where `search_path` names `catalog_name`. A path that
    /// does not name it has the catalog first. Without a search path or a catalog name, the
    /// list is [`Self::search_order_targets`].
    pub(crate) fn search_order_with_catalog(
        &self,
        search_path: Option<&[String]>,
        catalog_name: Option<&str>,
    ) -> SearchOrder {
        let mut order = self.search_order_targets(search_path);
        if let (Some(search_path), Some(catalog_name)) = (search_path, catalog_name) {
            let names_before = search_path
                .iter()
                .position(|name| name == catalog_name)
                .unwrap_or(0);
            let position = self
                .search_order_targets(Some(&search_path[..names_before]))
                .len();
            order.insert(position, NamespaceRef::root_of(MAIN_DB_ID));
        }
        order
    }
}

#[cfg(test)]
mod tests {
    use super::{
        demangle_name, has_mangled_prefix, is_reserved_object_name, mangle_name, NamespaceId,
        NamespaceRef, Qualifier, Qualifiers,
    };
    use crate::{MAIN_DB_ID, TEMP_DB_ID};

    #[test]
    fn the_prefix_of_a_mangled_name_is_found_without_its_id() {
        assert!(has_mangled_prefix("__turso_ns17_t"));
        assert!(has_mangled_prefix("__turso_nst"));
        assert!(!has_mangled_prefix("sqlite_t"));
        assert!(!has_mangled_prefix("t"));
    }

    #[test]
    fn the_root_of_a_database_is_namespace_zero_of_that_database() {
        let namespace = NamespaceRef::root_of(3);
        assert_eq!(namespace.database_id, 3);
        assert_eq!(namespace.id, NamespaceId::ROOT);
        assert!(namespace.id.is_root());
        assert!(!NamespaceId::new(1).is_root());
        assert_ne!(NamespaceRef::root_of(3), NamespaceRef::root_of(MAIN_DB_ID));
    }

    fn namespaces_with_app_and_other() -> Qualifiers {
        let namespaces = Qualifiers::default();
        namespaces.add(Qualifier::database("app", 2));
        namespaces.add(Qualifier::database("other", 3));
        namespaces
    }

    fn names(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    fn names_of(namespaces: &[Qualifier]) -> Vec<&str> {
        namespaces
            .iter()
            .map(|namespace| namespace.name.as_str())
            .collect()
    }

    #[test]
    fn no_search_path_orders_main_then_the_other_databases() {
        let namespaces = namespaces_with_app_and_other();
        assert_eq!(
            names_of(&namespaces.search_order(None)),
            vec!["main", "app", "other"]
        );
    }

    #[test]
    fn the_search_order_targets_are_the_targets_of_the_search_order() {
        let namespaces = namespaces_with_app_and_other();
        let search_path = names(&["missing", "other", "main", "app", "other", "temp"]);
        for search_path in [None, Some(search_path.as_slice())] {
            let targets: Vec<_> = namespaces
                .search_order(search_path)
                .into_iter()
                .map(|namespace| namespace.target)
                .collect();
            assert_eq!(
                namespaces.search_order_targets(search_path).as_slice(),
                targets.as_slice()
            );
        }
    }

    #[test]
    fn search_path_orders_the_names_that_exist_once_each() {
        let namespaces = namespaces_with_app_and_other();
        let search_path = names(&["missing", "other", "main", "app", "other", "temp"]);
        assert_eq!(
            names_of(&namespaces.search_order(Some(&search_path))),
            vec!["other", "main", "app"]
        );
    }

    #[test]
    fn search_path_names_are_matched_as_written() {
        let namespaces = namespaces_with_app_and_other();
        let search_path = names(&["MAIN", "App"]);
        assert!(namespaces.search_order(Some(&search_path)).is_empty());
    }

    #[test]
    fn search_path_with_no_existing_name_is_empty() {
        let namespaces = namespaces_with_app_and_other();
        let search_path = names(&["missing", "temp"]);
        assert!(namespaces.search_order(Some(&search_path)).is_empty());
        assert!(namespaces.search_order(Some(&[])).is_empty());
    }

    #[test]
    fn a_second_name_for_main_is_not_an_other_database() {
        let namespaces = namespaces_with_app_and_other();
        namespaces.add(Qualifier::database("public", MAIN_DB_ID));
        assert_eq!(namespaces.database_id("public"), Some(MAIN_DB_ID));
        assert_eq!(namespaces.of_database(MAIN_DB_ID).unwrap().name, "main");
        assert_eq!(
            names_of(&namespaces.attached_databases()),
            vec!["app", "other"]
        );
        let search_path = names(&["public", "main", "app"]);
        assert_eq!(
            names_of(&namespaces.search_order(Some(&search_path))),
            vec!["public", "app"]
        );
    }

    #[test]
    fn a_namespace_of_main_that_is_not_its_root_is_its_own_entry_of_the_search_order() {
        let namespaces = namespaces_with_app_and_other();
        namespaces.add(Qualifier::database("public", MAIN_DB_ID));
        let app_in_main = Qualifier {
            name: "app_in_main".to_string(),
            target: NamespaceRef {
                database_id: MAIN_DB_ID,
                id: NamespaceId::new(17),
            },
        };
        namespaces.add(app_in_main.clone());
        let found = namespaces.get("app_in_main").unwrap();
        assert_eq!(found, app_in_main);
        assert_eq!(found.database_id(), MAIN_DB_ID);
        assert!(!found.is_database());
        assert!(namespaces.get("app").unwrap().is_database());
        assert_eq!(
            namespaces.name_of(app_in_main.target).as_deref(),
            Some("app_in_main")
        );
        assert_eq!(
            namespaces
                .name_of(NamespaceRef::root_of(MAIN_DB_ID))
                .as_deref(),
            Some("main")
        );
        assert_eq!(
            names_of(&namespaces.attached_databases()),
            vec!["app", "other"]
        );
        let search_path = names(&["app_in_main", "public", "main", "app_in_main"]);
        let order = namespaces.search_order(Some(&search_path));
        assert_eq!(names_of(&order), vec!["app_in_main", "public"]);
        assert_eq!(order[0].target.id, NamespaceId::new(17));
        assert_eq!(order[1].target, NamespaceRef::root_of(MAIN_DB_ID));
    }

    #[test]
    fn a_namespace_is_its_own_entry_of_the_search_order() {
        let namespaces = namespaces_with_app_and_other();
        namespaces.add(Qualifier::database("public", MAIN_DB_ID));
        let all = namespaces.with_namespaces([(NamespaceId::new(17), "app_in_main")]);
        let app = all.get("app_in_main").unwrap();
        assert_eq!(app.database_id(), MAIN_DB_ID);
        assert!(!app.is_database());
        assert_eq!(app.mangle_name("t"), "__turso_ns17_t");
        assert_eq!(all.get("app").unwrap().mangle_name("t"), "t");
        assert_eq!(all.name_of(app.target).as_deref(), Some("app_in_main"));
        assert_eq!(
            all.name_of(NamespaceRef::root_of(MAIN_DB_ID)).as_deref(),
            Some("main")
        );
        assert_eq!(names_of(&all.attached_databases()), vec!["app", "other"]);
        let search_path = names(&["app_in_main", "public", "main", "app_in_main"]);
        let order = all.search_order(Some(&search_path));
        assert_eq!(names_of(&order), vec!["app_in_main", "public"]);
        assert_eq!(order[0].target.id, NamespaceId::new(17));
        assert_eq!(order[1].target, NamespaceRef::root_of(MAIN_DB_ID));
    }

    #[test]
    fn namespaces_are_hidden_by_databases_of_the_same_name() {
        let namespaces = namespaces_with_app_and_other();
        let all = namespaces
            .with_namespaces([(NamespaceId::new(1), "app"), (NamespaceId::new(2), "shop")]);
        assert_eq!(all.get("app").unwrap().database_id(), 2);
        assert_eq!(
            all.get("shop").unwrap(),
            Qualifier::in_main("shop", NamespaceId::new(2))
        );
    }

    #[test]
    fn a_mangled_name_says_which_namespace_the_object_is_in() {
        assert_eq!(mangle_name(NamespaceId::ROOT, "t"), "t");
        assert_eq!(mangle_name(NamespaceId::new(17), "t"), "__turso_ns17_t");
        assert_eq!(
            mangle_name(NamespaceId::new(1), "sub.t"),
            "__turso_ns1_sub.t"
        );
        assert_eq!(demangle_name(true, "t"), (NamespaceId::ROOT, "t"));
        assert_eq!(
            demangle_name(false, "__turso_ns17_t"),
            (NamespaceId::ROOT, "__turso_ns17_t")
        );
        assert_eq!(
            demangle_name(true, "__turso_ns17_t"),
            (NamespaceId::new(17), "t")
        );
        assert_eq!(
            demangle_name(true, "__turso_ns1_sub.t"),
            (NamespaceId::new(1), "sub.t")
        );
        assert_eq!(
            demangle_name(true, "__turso_ns17"),
            (NamespaceId::ROOT, "__turso_ns17")
        );
        assert_eq!(
            demangle_name(true, "__turso_nsx_t"),
            (NamespaceId::ROOT, "__turso_nsx_t")
        );
        assert_eq!(
            demangle_name(true, "__turso_ns0_t"),
            (NamespaceId::ROOT, "__turso_ns0_t")
        );
    }

    #[test]
    fn mangled_names_are_reserved() {
        assert!(is_reserved_object_name(true, "__turso_ns17_t"));
        assert!(is_reserved_object_name(true, "__turso_nst"));
        assert!(is_reserved_object_name(
            true,
            "__turso_internal_namespace_17_app"
        ));
        assert!(is_reserved_object_name(true, "sqlite_t"));
        assert!(!is_reserved_object_name(true, "__turso_t"));
        assert!(!is_reserved_object_name(true, "t"));
        assert!(!is_reserved_object_name(false, "__turso_ns17_t"));
        assert!(is_reserved_object_name(
            false,
            "__turso_internal_namespace_17_app"
        ));
        assert!(is_reserved_object_name(false, "sqlite_t"));
    }

    #[test]
    fn main_and_temp_always_exist() {
        let namespaces = namespaces_with_app_and_other();
        assert_eq!(namespaces.database_id("main"), Some(MAIN_DB_ID));
        assert_eq!(namespaces.database_id("temp"), Some(TEMP_DB_ID));
        assert_eq!(namespaces.of_database(TEMP_DB_ID).unwrap().name, "temp");
        assert_eq!(namespaces.remove("other"), Some(3));
        assert_eq!(namespaces.of_database(3), None);
        assert_eq!(names_of(&namespaces.attached_databases()), vec!["app"]);
    }
}
