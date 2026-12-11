//! The rule that says which objects are pinned, from the files of
//! PostgreSQL.
//!
//! [`PinRule`] is the code of the rule, which `turso_pg_catalog` has too.
//! This module reads the oids that the rule names: the oid ranges and the
//! oid of `public` from `pin_oids.h`, and the oids of three catalogs from
//! `postgres.bki`. It then checks the rule against the
//! rows of `initdb.bki`, and writes the constants of the generated file.

use crate::bki::Catalog;
use crate::pinned::PinRule;

/// The oids of `pin_oids.h`.
pub(crate) struct PinOids {
    /// `FirstGenbkiObjectId`: `genbki.pl` gives the oids from here on to
    /// the rows that have no oid in the catalog data files.
    pub(crate) first_genbki_object_id: u32,
    /// `FirstUnpinnedObjectId`: see [`PinRule::first_unpinned_object_id`].
    pub(crate) first_unpinned_object_id: u32,
    /// `FirstNormalObjectId`: the first oid of an object that a statement
    /// creates after `initdb`.
    pub(crate) first_normal_object_id: u32,
    /// `PG_PUBLIC_NAMESPACE`: the oid of the schema `public`.
    pub(crate) public_namespace: u32,
}

impl PinOids {
    /// Reads the oids from `defines`, the text of `pin_oids.h`: a
    /// `#define` line of PostgreSQL for each oid.
    pub(crate) fn parse(defines: &str) -> Result<Self, String> {
        let define = |name: &str| {
            defines
                .lines()
                .find_map(|line| {
                    let mut words = line.split_whitespace();
                    (words.next() == Some("#define") && words.next() == Some(name))
                        .then(|| words.next())
                        .flatten()
                })
                .and_then(|value| value.parse::<u32>().ok())
                .ok_or_else(|| format!("pin_oids.h: no #define of {name} with a number"))
        };
        let oids = Self {
            first_genbki_object_id: define("FirstGenbkiObjectId")?,
            first_unpinned_object_id: define("FirstUnpinnedObjectId")?,
            first_normal_object_id: define("FirstNormalObjectId")?,
            public_namespace: define("PG_PUBLIC_NAMESPACE")?,
        };
        if !(oids.first_genbki_object_id <= oids.first_unpinned_object_id
            && oids.first_unpinned_object_id <= oids.first_normal_object_id)
        {
            return Err("pin_oids.h: the oid ranges are not in order".to_string());
        }
        Ok(oids)
    }
}

/// The rule for the catalogs of `postgres.bki`, with the oids of `oids`.
pub(crate) fn rule(catalogs: &[Catalog], oids: &PinOids) -> Result<PinRule, String> {
    let catalog_oid = |name: &str| {
        catalogs
            .iter()
            .find(|catalog| catalog.name == name)
            .map(|catalog| catalog.oid)
            .ok_or_else(|| format!("postgres.bki has no catalog {name}"))
    };
    let rule = PinRule {
        first_unpinned_object_id: oids.first_unpinned_object_id,
        large_object_catalog: catalog_oid("pg_largeobject")?,
        namespace_catalog: catalog_oid("pg_namespace")?,
        public_namespace: oids.public_namespace,
        database_catalog: catalog_oid("pg_database")?,
    };
    check_dependencies(catalogs, &rule)?;
    Ok(rule)
}

/// Fails when a row of `pg_depend` or `pg_shdepend` names a pinned object
/// as the object that another one depends on.
///
/// PostgreSQL records no dependency on a pinned object, and `initdb.bki`
/// has the dependencies that PostgreSQL itself recorded. A release whose
/// `IsPinnedObject` no longer pins an object that has such a row thus stops
/// the generation here, until [`PinRule::is_pinned`] has the new rule. The
/// check does not find another change: no row names `public` or a database,
/// so a release that pins one of them passes.
fn check_dependencies(catalogs: &[Catalog], rule: &PinRule) -> Result<(), String> {
    for name in ["pg_depend", "pg_shdepend"] {
        let Some(catalog) = catalogs.iter().find(|catalog| catalog.name == name) else {
            continue;
        };
        let column = |column: &str| {
            catalog
                .columns
                .iter()
                .position(|candidate| candidate.name == column)
                .ok_or_else(|| format!("{name} has no column {column}"))
        };
        let (class, object) = (column("refclassid")?, column("refobjid")?);
        for row in &catalog.rows {
            let oid = |position: usize| {
                row[position]
                    .text()
                    .parse::<u32>()
                    .map_err(|_| format!("{name}: {} is not an oid", row[position].text()))
            };
            let (class, object) = (oid(class)?, oid(object)?);
            if rule.is_pinned(class, object) {
                return Err(format!(
                    "{name} has a dependency on the object {object} of the catalog {class}, \
                     which the pin rule says is pinned: IsPinnedObject of PostgreSQL has \
                     another rule than PinRule::is_pinned"
                ));
            }
        }
    }
    Ok(())
}

/// Writes the oid ranges and the rule as constants of the generated file.
pub(crate) fn emit(code: &mut String, oids: &PinOids, rule: &PinRule) {
    let PinOids {
        first_genbki_object_id,
        first_unpinned_object_id,
        first_normal_object_id,
        public_namespace,
    } = oids;
    let PinRule {
        first_unpinned_object_id: _,
        large_object_catalog,
        namespace_catalog,
        public_namespace: _,
        database_catalog,
    } = rule;
    code.push_str(&format!(
        "
/// PostgreSQL's `FirstGenbkiObjectId`: `genbki.pl` gives the oids from here
/// on to the rows that have no oid in the catalog data files. A smaller oid
/// is written by hand and is the same in each release.
pub const FIRST_GENBKI_OBJECT_ID: Oid = {first_genbki_object_id};

/// PostgreSQL's `FirstUnpinnedObjectId`: `initdb` gives the oids from here
/// on to the objects that it makes after the objects that the system needs.
pub const FIRST_UNPINNED_OBJECT_ID: Oid = {first_unpinned_object_id};

/// PostgreSQL's `FirstNormalObjectId`: the first oid of an object that a
/// statement creates.
pub const FIRST_NORMAL_OBJECT_ID: Oid = {first_normal_object_id};

/// PostgreSQL's `PG_PUBLIC_NAMESPACE`: the oid of the schema `public`.
pub const PG_PUBLIC_NAMESPACE: Oid = {public_namespace};

/// The rule that says which objects are pinned, with the oids of this
/// release of PostgreSQL.
pub const PIN_RULE: PinRule = PinRule {{
    first_unpinned_object_id: FIRST_UNPINNED_OBJECT_ID,
    large_object_catalog: {large_object_catalog},
    namespace_catalog: {namespace_catalog},
    public_namespace: PG_PUBLIC_NAMESPACE,
    database_catalog: {database_catalog},
}};
"
    ));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bki::parse;

    /// The lines that update.sh takes from transam.h and pg_namespace_d.h.
    const DEFINES: &str = "\
#define FirstGenbkiObjectId\t\t10000
#define FirstUnpinnedObjectId\t12000
#define FirstNormalObjectId\t\t16384
#define PG_PUBLIC_NAMESPACE 2200
";

    /// The catalogs that the rule names, and `pg_depend` with `rows`.
    fn catalogs(rows: &str) -> Vec<Catalog> {
        parse(&format!(
            "create pg_largeobject 2613\n (\n loid = oid\n )\n\
             create pg_namespace 2615\n (\n oid = oid\n )\n\
             create pg_database 1262\n (\n oid = oid\n )\n\
             create pg_depend 2608\n (\n classid = oid ,\n objid = oid ,\n \
             refclassid = oid ,\n refobjid = oid\n )\n\
             open pg_depend\n{rows}close pg_depend\n"
        ))
        .unwrap()
    }

    fn rule_of(rows: &str) -> Result<PinRule, String> {
        rule(&catalogs(rows), &PinOids::parse(DEFINES).unwrap())
    }

    #[test]
    fn the_oids_of_the_rule_are_read_from_the_files() {
        assert_eq!(
            rule_of("").unwrap(),
            PinRule {
                first_unpinned_object_id: 12000,
                large_object_catalog: 2613,
                namespace_catalog: 2615,
                public_namespace: 2200,
                database_catalog: 1262,
            }
        );
    }

    #[test]
    fn a_file_without_an_oid_of_the_rule_stops_the_generation() {
        let without_public = DEFINES.replace("PG_PUBLIC_NAMESPACE", "PG_OTHER_NAMESPACE");
        assert_eq!(
            PinOids::parse(&without_public).err(),
            Some("pin_oids.h: no #define of PG_PUBLIC_NAMESPACE with a number".to_string())
        );
        // A value that is an expression is not read as a number.
        let expression = DEFINES.replace("12000", "(FirstGenbkiObjectId+2000)");
        assert_eq!(
            PinOids::parse(&expression).err(),
            Some("pin_oids.h: no #define of FirstUnpinnedObjectId with a number".to_string())
        );
    }

    #[test]
    fn the_rule_is_that_of_postgresql() {
        let rule = rule_of("").unwrap();
        // pg_type 16 (bool) and the schema pg_catalog.
        assert!(rule.is_pinned(1247, 16));
        assert!(rule.is_pinned(2615, 11));
        // An oid that genbki.pl gives is pinned too.
        assert!(rule.is_pinned(2605, 10000));
        assert!(rule.is_pinned(1247, 11999));
        // The objects that initdb makes last, and those of a user.
        assert!(!rule.is_pinned(2615, 12000));
        assert!(!rule.is_pinned(1259, 16384));
        // public, a large object and a database, whatever their oids.
        assert!(!rule.is_pinned(2615, 2200));
        assert!(!rule.is_pinned(2613, 5));
        assert!(!rule.is_pinned(1262, 1));
        // The oid of public in another catalog is pinned.
        assert!(rule.is_pinned(1247, 2200));
    }

    #[test]
    fn a_dependency_on_a_pinned_object_stops_the_generation() {
        // A view of information_schema depends on that schema and on
        // public, and neither is pinned.
        rule_of("insert ( 1259 13300 2615 13293 )\ninsert ( 1259 13300 2615 2200 )\n").unwrap();
        // PostgreSQL records no dependency on pg_catalog.
        let error = rule_of("insert ( 1259 13300 2615 11 )\n").unwrap_err();
        assert!(
            error.starts_with("pg_depend has a dependency on the object 11 of the catalog 2615"),
            "{error}"
        );
    }
}
