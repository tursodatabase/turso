//! Access control lists, PostgreSQL's `aclitem[]`. The relation catalog
//! stores a relation's list with role oids, as PostgreSQL's `aclitem` holds
//! them, so renaming or dropping a role never has to rewrite a list;
//! `pg_class.relacl` shows it with role names, in PostgreSQL's text form:
//! `{owner=arwdDxtm/owner,reader=r/owner}`.

use std::collections::BTreeMap;
use std::fmt;

use turso_core::ast;
use turso_core::Value;
use turso_pg_catalog::{Oid, PgClass, PG_ATTRIBUTE, PG_AUTHID};

use crate::catalog_array::{parse_text_array_of_texts, text_array_literal};
use crate::classes::ClassKind;

/// The oid that stands for `PUBLIC`, every role, which the text form writes
/// as an empty name. PostgreSQL's `ACL_ID_PUBLIC`.
pub(crate) const PUBLIC_OID: i64 = 0;

bitflags::bitflags! {
    /// A set of privileges, each with PostgreSQL's letter.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub(crate) struct Privileges: u16 {
        const INSERT = 1 << 0;
        const SELECT = 1 << 1;
        const UPDATE = 1 << 2;
        const DELETE = 1 << 3;
        const TRUNCATE = 1 << 4;
        const REFERENCES = 1 << 5;
        const TRIGGER = 1 << 6;
        const EXECUTE = 1 << 7;
        const USAGE = 1 << 8;
        const CREATE = 1 << 9;
        const TEMPORARY = 1 << 10;
        const CONNECT = 1 << 11;
        const SET = 1 << 12;
        const ALTER_SYSTEM = 1 << 13;
        const MAINTAIN = 1 << 14;
    }
}

/// Each privilege with its letter, in the order an `aclitem` lists them:
/// PostgreSQL's `ACL_ALL_RIGHTS_STR`.
const PRIVILEGE_LETTERS: [(Privileges, char); 15] = [
    (Privileges::INSERT, 'a'),
    (Privileges::SELECT, 'r'),
    (Privileges::UPDATE, 'w'),
    (Privileges::DELETE, 'd'),
    (Privileges::TRUNCATE, 'D'),
    (Privileges::REFERENCES, 'x'),
    (Privileges::TRIGGER, 't'),
    (Privileges::EXECUTE, 'X'),
    (Privileges::USAGE, 'U'),
    (Privileges::CREATE, 'C'),
    (Privileges::TEMPORARY, 'T'),
    (Privileges::CONNECT, 'c'),
    (Privileges::SET, 's'),
    (Privileges::ALTER_SYSTEM, 'A'),
    (Privileges::MAINTAIN, 'm'),
];

impl Privileges {
    /// The privileges a relation's owner has by default: PostgreSQL's
    /// `ACL_ALL_RIGHTS_RELATION`.
    pub(crate) const RELATION: Self = Self::INSERT
        .union(Self::SELECT)
        .union(Self::UPDATE)
        .union(Self::DELETE)
        .union(Self::TRUNCATE)
        .union(Self::REFERENCES)
        .union(Self::TRIGGER)
        .union(Self::MAINTAIN);

    /// The privileges a sequence's owner has by default: PostgreSQL's
    /// `ACL_ALL_RIGHTS_SEQUENCE`.
    pub(crate) const SEQUENCE: Self = Self::SELECT.union(Self::UPDATE).union(Self::USAGE);

    /// The privileges a schema's owner has by default: PostgreSQL's
    /// `ACL_ALL_RIGHTS_SCHEMA`.
    pub(crate) const SCHEMA: Self = Self::USAGE.union(Self::CREATE);

    /// The privileges that a column can have: PostgreSQL's
    /// `ACL_ALL_RIGHTS_COLUMN`.
    pub(crate) const COLUMN: Self = Self::SELECT
        .union(Self::INSERT)
        .union(Self::UPDATE)
        .union(Self::REFERENCES);

    /// Every privilege that a relation of `kind` has.
    fn all_on(kind: ClassKind) -> Self {
        match kind {
            ClassKind::Sequence => Self::SEQUENCE,
            ClassKind::Table
            | ClassKind::View
            | ClassKind::MaterializedView
            | ClassKind::Index
            | ClassKind::CompositeType => Self::RELATION,
        }
    }

    /// The privileges that `GRANT privileges` gives, or `REVOKE privileges`
    /// takes away, on a relation of `kind`. As in PostgreSQL, `ALL` is every
    /// privilege of the kind, and a privilege the kind does not have, such
    /// as INSERT on a sequence, is left out.
    pub(crate) fn named_on(kind: impl Into<ClassKind>, privileges: &[ast::Privilege]) -> Self {
        Self::named_of(Self::all_on(kind.into()), privileges)
    }

    /// The privileges of `privileges` that are among `all`, the privileges
    /// that the kind of object has. `ALL` is all of them.
    pub(crate) fn named_of(all: Self, privileges: &[ast::Privilege]) -> Self {
        let named = privileges.iter().fold(Self::empty(), |named, privilege| {
            named
                | match privilege {
                    ast::Privilege::Select => Self::SELECT,
                    ast::Privilege::Insert => Self::INSERT,
                    ast::Privilege::Update => Self::UPDATE,
                    ast::Privilege::Delete => Self::DELETE,
                    ast::Privilege::Truncate => Self::TRUNCATE,
                    ast::Privilege::References => Self::REFERENCES,
                    ast::Privilege::Trigger => Self::TRIGGER,
                    ast::Privilege::Maintain => Self::MAINTAIN,
                    ast::Privilege::Usage => Self::USAGE,
                    ast::Privilege::Create => Self::CREATE,
                    ast::Privilege::All => all,
                }
        });
        named & all
    }

    /// Reads the letters of an `aclitem`, such as `arwdDxtm`. A `*` after a
    /// letter, the grant option, is not stored, since GRANT cannot give it.
    fn from_letters(letters: &str) -> Option<Self> {
        let mut privileges = Self::empty();
        for letter in letters.chars() {
            let (privilege, _) = PRIVILEGE_LETTERS
                .iter()
                .find(|(_, known)| *known == letter)?;
            privileges |= *privilege;
        }
        Some(privileges)
    }
}

impl fmt::Display for Privileges {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (privilege, letter) in PRIVILEGE_LETTERS {
            if self.contains(privilege) {
                write!(f, "{letter}")?;
            }
        }
        Ok(())
    }
}

/// One entry of a list: what `grantor` gave `grantee`, both role oids, the
/// grantee [`PUBLIC_OID`] for everyone.
#[derive(Clone, Debug, PartialEq, Eq)]
struct AclItem {
    grantee: i64,
    privileges: Privileges,
    grantor: i64,
}

impl AclItem {
    /// The `aclitem` text, `grantee=privileges/grantor`, naming the roles as
    /// `role_name` does.
    fn text(&self, role_name: &dyn Fn(i64) -> String) -> String {
        let grantee = if self.grantee == PUBLIC_OID {
            String::new()
        } else {
            role_name(self.grantee)
        };
        format!("{grantee}={}/{}", self.privileges, role_name(self.grantor))
    }

    /// Reads `grantee=privileges/grantor`, with the roles as `role_oid`
    /// reads them. An empty grantee is PUBLIC.
    fn parse(text: &str, role_oid: &dyn Fn(&str) -> Option<i64>) -> Option<Self> {
        let (grantee, rest) = split_role_name(text, Some('='))?;
        let (letters, grantor) = rest.split_once('/')?;
        let (grantor, _) = split_role_name(grantor, None)?;
        Some(Self {
            grantee: if grantee.is_empty() {
                PUBLIC_OID
            } else {
                role_oid(&grantee)?
            },
            privileges: Privileges::from_letters(letters)?,
            grantor: role_oid(&grantor)?,
        })
    }
}

/// Reads the role name at the start of `text`, as PostgreSQL's `getid`
/// does: bare up to `end`, or between double quotes with `""` for a quote.
/// Returns the name and the text after `end`. With `end` None, the name is
/// the rest of the text.
fn split_role_name(text: &str, end: Option<char>) -> Option<(String, &str)> {
    let Some(quoted) = text.strip_prefix('"') else {
        return match end {
            Some(end) => text
                .split_once(end)
                .map(|(name, rest)| (name.to_string(), rest)),
            None => Some((text.to_string(), "")),
        };
    };
    let mut name = String::new();
    let mut chars = quoted.char_indices();
    while let Some((position, c)) = chars.next() {
        if c != '"' {
            name.push(c);
            continue;
        }
        let rest = &quoted[position + 1..];
        if rest.starts_with('"') {
            name.push('"');
            chars.next();
            continue;
        }
        return match end {
            Some(end) => rest.strip_prefix(end).map(|rest| (name, rest)),
            None => rest.is_empty().then_some((name, "")),
        };
    }
    None
}

/// Writes a role name as PostgreSQL's `putid` does: quoted when it has a
/// character other than a letter, digit or underscore, with `"` doubled.
pub(crate) fn acl_role_name(name: &str) -> String {
    if name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
        return name.to_string();
    }
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The access control list of a relation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Acl {
    items: Vec<AclItem>,
}

impl Acl {
    /// The list a relation has before any `GRANT`, which PostgreSQL's
    /// `acldefault` gives: the owner holds every privilege of the kind.
    pub(crate) fn default_for(kind: impl Into<ClassKind>, owner: i64) -> Self {
        Self::default_for_owner(owner, Privileges::all_on(kind.into()))
    }

    /// The list of an object that `owner` owns and that has not been
    /// granted on: the owner holds `privileges`, every privilege of the kind
    /// of object, as PostgreSQL's `acldefault` gives it.
    pub(crate) fn default_for_owner(owner: i64, privileges: Privileges) -> Self {
        Self {
            items: vec![AclItem {
                grantee: owner,
                privileges,
                grantor: owner,
            }],
        }
    }

    /// The list `items` of a built-in pg_class or pg_attribute row. Items name built-in roles.
    fn of_builtin_row(items: &[&str]) -> Self {
        let role_oid = |name: &str| {
            PG_AUTHID
                .iter()
                .find(|role| role.rolname == name)
                .map(|role| i64::from(role.oid))
        };
        let items = items.iter().map(|item| {
            AclItem::parse(item, &role_oid)
                .unwrap_or_else(|| panic!("the built-in list item {item} is an aclitem"))
        });
        Self {
            items: items.collect(),
        }
    }

    /// `relacl` of the built-in `relation`, as initdb sets it. None when it has no list.
    pub(crate) fn of_builtin_relation(relation: Oid) -> Option<Self> {
        PgClass::by_oid(relation)
            .expect("a built-in relation has a built-in row of pg_class")
            .relacl
            .map(Self::of_builtin_row)
    }

    /// Reads the stored form, which [`Acl::stored_text`] writes.
    pub(crate) fn parse(text: &str) -> Option<Self> {
        Self::parse_items(text, &|item| AclItem::parse(item, &|oid| oid.parse().ok()))
    }

    /// Reads the form that [`Acl::display_text`] writes, with role names,
    /// which `role_oid` turns into oids.
    pub(crate) fn parse_display(
        text: &str,
        role_oid: &dyn Fn(&str) -> Option<i64>,
    ) -> Option<Self> {
        Self::parse_items(text, &|item| AclItem::parse(item, role_oid))
    }

    fn parse_items(text: &str, parse_item: &dyn Fn(&str) -> Option<AclItem>) -> Option<Self> {
        let items = parse_text_array_of_texts(text)?
            .iter()
            .map(|element| match element {
                Value::Text(item) => parse_item(item.as_str()),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()?;
        Some(Self { items })
    }

    /// The list as the relation catalog stores it, with role oids.
    pub(crate) fn stored_text(&self) -> String {
        self.text(&|oid| oid.to_string())
    }

    /// The list as `pg_class.relacl` shows it, with the role names that
    /// `role_name` gives, quoted as PostgreSQL quotes them.
    pub(crate) fn display_text(&self, role_name: &dyn Fn(i64) -> String) -> String {
        self.text(&|oid| acl_role_name(&role_name(oid)))
    }

    fn text(&self, role_name: &dyn Fn(i64) -> String) -> String {
        let items: Vec<String> = self.items.iter().map(|item| item.text(role_name)).collect();
        text_array_literal(items.iter().map(String::as_str))
    }

    /// Adds `granted` from `grantor` for `grantee`, into the entry the two
    /// already share or a new one at the end, as PostgreSQL's
    /// `merge_acl_with_grant` does.
    pub(crate) fn grant(&mut self, grantee: i64, granted: Privileges, grantor: i64) {
        if granted.is_empty() {
            return;
        }
        let item = self
            .items
            .iter_mut()
            .find(|item| item.grantee == grantee && item.grantor == grantor);
        match item {
            Some(item) => item.privileges |= granted,
            None => self.items.push(AclItem {
                grantee,
                privileges: granted,
                grantor,
            }),
        }
    }

    /// Takes `revoked` away from the entry that `grantor` gave `grantee`,
    /// and drops the entry once it has no privileges left, as PostgreSQL's
    /// `merge_acl_with_grant` does for REVOKE. What other grantors gave
    /// `grantee` stays.
    pub(crate) fn revoke(&mut self, grantee: i64, revoked: Privileges, grantor: i64) {
        let Some(index) = self
            .items
            .iter()
            .position(|item| item.grantee == grantee && item.grantor == grantor)
        else {
            return;
        };
        let item = &mut self.items[index];
        item.privileges.remove(revoked);
        if item.privileges.is_empty() {
            self.items.remove(index);
        }
    }

    /// Whether the list gives `roles` together, by oid or through `PUBLIC`,
    /// every privilege of `wanted`. A role has the privileges of each role
    /// it inherits from, so a check names all of them.
    pub(crate) fn grants(&self, roles: &[i64], wanted: Privileges) -> bool {
        self.items
            .iter()
            .filter(|item| roles.contains(&item.grantee) || item.grantee == PUBLIC_OID)
            .fold(Privileges::empty(), |given, item| given | item.privileges)
            .contains(wanted)
    }

    /// Whether the list gives any of `roles`, by oid or through `PUBLIC`,
    /// any privilege at all.
    pub(crate) fn gives_anything_to(&self, roles: &[i64]) -> bool {
        self.items.iter().any(|item| {
            (roles.contains(&item.grantee) || item.grantee == PUBLIC_OID)
                && !item.privileges.is_empty()
        })
    }

    /// Whether the list gives any of `roles`, by oid or through `PUBLIC`,
    /// one of `privileges`.
    pub(crate) fn gives_any_of(&self, roles: &[i64], privileges: Privileges) -> bool {
        self.items.iter().any(|item| {
            (roles.contains(&item.grantee) || item.grantee == PUBLIC_OID)
                && item.privileges.intersects(privileges)
        })
    }

    /// The grantee, the privileges and the grantor of each entry.
    pub(crate) fn entries(&self) -> impl Iterator<Item = (i64, Privileges, i64)> + '_ {
        self.items
            .iter()
            .map(|item| (item.grantee, item.privileges, item.grantor))
    }

    /// Whether role `oid` is a grantee or a grantor of an entry.
    pub(crate) fn names_role(&self, oid: i64) -> bool {
        self.items
            .iter()
            .any(|item| item.grantee == oid || item.grantor == oid)
    }

    /// Makes `new_owner` stand wherever `old_owner` stood, as grantee and as
    /// grantor, as PostgreSQL's `aclnewowner` does. Two entries that become
    /// the same pair merge into the earlier one.
    pub(crate) fn change_owner(&mut self, old_owner: i64, new_owner: i64) {
        for item in &mut self.items {
            if item.grantee == old_owner {
                item.grantee = new_owner;
            }
            if item.grantor == old_owner {
                item.grantor = new_owner;
            }
        }
        let mut merged: Vec<AclItem> = Vec::with_capacity(self.items.len());
        for item in self.items.drain(..) {
            match merged
                .iter_mut()
                .find(|earlier| earlier.grantee == item.grantee && earlier.grantor == item.grantor)
            {
                Some(earlier) => earlier.privileges |= item.privileges,
                None => merged.push(item),
            }
        }
        self.items = merged;
    }
}

/// The access control lists of the columns of a relation, by column name:
/// PostgreSQL's `pg_attribute.attacl` of each column. A column that no
/// `GRANT` gave a privilege on has no list, and neither has a column whose
/// privileges were all revoked, as in PostgreSQL. The owner's privileges are
/// in the list of the relation, so a column has no default list.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ColumnAcls {
    by_column: BTreeMap<String, Acl>,
}

impl ColumnAcls {
    /// `attacl` of each column of the built-in `relation`, as initdb sets it.
    pub(crate) fn of_builtin_relation(relation: Oid) -> Self {
        let by_column = PG_ATTRIBUTE
            .iter()
            .filter(|column| column.attrelid == relation)
            .filter_map(|column| {
                let acl = Acl::of_builtin_row(column.attacl?);
                Some((column.attname.to_string(), acl))
            })
            .collect();
        Self { by_column }
    }

    /// Reads the stored form, which [`ColumnAcls::stored_text`] writes.
    pub(crate) fn parse(text: &str) -> Option<Self> {
        let elements = parse_text_array_of_texts(text)?;
        let mut by_column = BTreeMap::new();
        for pair in elements.chunks(2) {
            let [Value::Text(column), Value::Text(acl)] = pair else {
                return None;
            };
            let acl = Acl::parse(acl.as_str())?;
            if acl.items.is_empty() || by_column.insert(column.as_str().to_string(), acl).is_some()
            {
                return None;
            }
        }
        Some(Self { by_column })
    }

    /// The lists as a statement gives them to the schema state: a text
    /// array of each column name followed by the stored text of its list.
    pub(crate) fn stored_text(&self) -> String {
        let texts: Vec<String> = self
            .by_column
            .iter()
            .flat_map(|(column, acl)| [column.clone(), acl.stored_text()])
            .collect();
        text_array_literal(texts.iter().map(String::as_str))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.by_column.is_empty()
    }

    /// Gives column `column` the list `acl`. False when the list is empty
    /// or the column has one already.
    pub(crate) fn set(&mut self, column: &str, acl: Acl) -> bool {
        !acl.items.is_empty() && self.by_column.insert(column.to_string(), acl).is_none()
    }

    /// The list of column `column`, None when it has none.
    pub(crate) fn get(&self, column: &str) -> Option<&Acl> {
        self.by_column.get(column)
    }

    /// The columns that have a list, with their lists, in the order of the
    /// column names.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&str, &Acl)> {
        self.by_column
            .iter()
            .map(|(column, acl)| (column.as_str(), acl))
    }

    /// Adds `granted` from `grantor` for `grantee` on column `column`.
    pub(crate) fn grant(&mut self, column: &str, grantee: i64, granted: Privileges, grantor: i64) {
        if granted.is_empty() {
            return;
        }
        self.by_column
            .entry(column.to_string())
            .or_default()
            .grant(grantee, granted, grantor);
    }

    /// Takes `revoked` away from what `grantor` gave `grantee` on column
    /// `column`.
    pub(crate) fn revoke(&mut self, column: &str, grantee: i64, revoked: Privileges, grantor: i64) {
        let Some(acl) = self.by_column.get_mut(column) else {
            return;
        };
        acl.revoke(grantee, revoked, grantor);
        if acl.items.is_empty() {
            self.by_column.remove(column);
        }
    }

    /// Takes `revoked` away from what `grantor` gave `grantee` on every
    /// column, as a `REVOKE` on the whole relation does in PostgreSQL.
    pub(crate) fn revoke_on_all_columns(
        &mut self,
        grantee: i64,
        revoked: Privileges,
        grantor: i64,
    ) {
        self.by_column.retain(|_, acl| {
            acl.revoke(grantee, revoked, grantor);
            !acl.items.is_empty()
        });
    }

    /// Gives the list of column `old_name` to `new_name`, the new name of
    /// the column.
    pub(crate) fn rename_column(&mut self, old_name: &str, new_name: &str) {
        if let Some(acl) = self.by_column.remove(old_name) {
            self.by_column.insert(new_name.to_string(), acl);
        }
    }

    /// Removes the list of column `column`, which the relation no longer
    /// has.
    pub(crate) fn drop_column(&mut self, column: &str) {
        self.by_column.remove(column);
    }

    /// [`Acl::change_owner`] for the list of each column.
    pub(crate) fn change_owner(&mut self, old_owner: i64, new_owner: i64) {
        for acl in self.by_column.values_mut() {
            acl.change_owner(old_owner, new_owner);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use turso_core::schema::RelationKind;

    const OWNER: i64 = 10;
    const READER: i64 = 16385;
    const STRANGER: i64 = 16386;

    fn names(oid: i64) -> String {
        match oid {
            OWNER => "postgres".to_string(),
            READER => "reader".to_string(),
            STRANGER => "my role".to_string(),
            other => other.to_string(),
        }
    }

    #[test]
    fn the_default_list_gives_the_owner_everything() {
        assert_eq!(
            Acl::default_for(RelationKind::Table, OWNER).display_text(&names),
            "{postgres=arwdDxtm/postgres}"
        );
        assert_eq!(
            Acl::default_for(RelationKind::Sequence, OWNER).stored_text(),
            "{10=rwU/10}"
        );
    }

    #[test]
    fn a_grant_adds_an_entry_once() {
        let mut acl = Acl::default_for(RelationKind::Table, OWNER);
        acl.grant(READER, Privileges::SELECT, OWNER);
        acl.grant(READER, Privileges::SELECT, OWNER);
        acl.grant(PUBLIC_OID, Privileges::SELECT, OWNER);
        acl.grant(OWNER, Privileges::SELECT, OWNER);
        assert_eq!(acl.stored_text(), "{10=arwdDxtm/10,16385=r/10,=r/10}");
        assert_eq!(
            acl.display_text(&names),
            "{postgres=arwdDxtm/postgres,reader=r/postgres,=r/postgres}"
        );
    }

    #[test]
    fn column_lists_read_back_from_their_stored_text() {
        let mut acls = ColumnAcls::default();
        acls.grant("id", READER, Privileges::SELECT, OWNER);
        acls.grant("a,b", READER, Privileges::UPDATE, OWNER);
        acls.grant("a,b", PUBLIC_OID, Privileges::SELECT, OWNER);

        let text = acls.stored_text();

        assert_eq!(text, r#"{"a,b","{16385=w/10,=r/10}",id,"{16385=r/10}"}"#);
        assert_eq!(ColumnAcls::parse(&text), Some(acls));
        assert_eq!(ColumnAcls::parse("{}"), Some(ColumnAcls::default()));
        assert_eq!(ColumnAcls::parse("{id}"), None);
        assert_eq!(ColumnAcls::parse("{id,{}}"), None);
    }

    #[test]
    fn a_column_whose_privileges_are_all_revoked_has_no_list() {
        let mut acls = ColumnAcls::default();
        acls.grant("id", READER, Privileges::SELECT | Privileges::UPDATE, OWNER);
        acls.grant("s", READER, Privileges::SELECT, OWNER);

        acls.revoke("id", READER, Privileges::UPDATE, OWNER);
        assert!(acls
            .get("id")
            .is_some_and(|acl| acl.grants(&[READER], Privileges::SELECT)));

        acls.revoke_on_all_columns(READER, Privileges::SELECT, OWNER);
        assert!(acls.is_empty());
    }

    #[test]
    fn column_lists_follow_a_renamed_and_a_dropped_column() {
        let mut acls = ColumnAcls::default();
        acls.grant("id", READER, Privileges::SELECT, OWNER);
        acls.grant("s", READER, Privileges::SELECT, OWNER);

        acls.rename_column("id", "key");
        acls.drop_column("s");

        let columns: Vec<&str> = acls.iter().map(|(column, _)| column).collect();
        assert_eq!(columns, vec!["key"]);
    }

    #[test]
    fn a_revoke_takes_privileges_out_of_the_entry() {
        let mut acl = Acl::default_for(RelationKind::Table, OWNER);
        acl.grant(READER, Privileges::SELECT | Privileges::INSERT, OWNER);
        acl.revoke(READER, Privileges::INSERT, OWNER);
        assert_eq!(acl.stored_text(), "{10=arwdDxtm/10,16385=r/10}");
        acl.revoke(READER, Privileges::UPDATE, OWNER);
        assert_eq!(acl.stored_text(), "{10=arwdDxtm/10,16385=r/10}");
    }

    #[test]
    fn a_revoke_of_every_privilege_drops_the_entry() {
        let mut acl = Acl::default_for(RelationKind::Table, OWNER);
        acl.grant(READER, Privileges::SELECT, OWNER);
        acl.grant(PUBLIC_OID, Privileges::SELECT, OWNER);
        acl.revoke(READER, Privileges::SELECT | Privileges::INSERT, OWNER);
        assert_eq!(acl.stored_text(), "{10=arwdDxtm/10,=r/10}");
        acl.revoke(PUBLIC_OID, Privileges::RELATION, OWNER);
        assert_eq!(acl.stored_text(), "{10=arwdDxtm/10}");
        acl.revoke(OWNER, Privileges::RELATION, OWNER);
        assert_eq!(acl.stored_text(), "{}");
    }

    #[test]
    fn a_revoke_changes_only_what_the_grantor_gave() {
        let mut acl = Acl::default_for(RelationKind::Table, OWNER);
        acl.grant(READER, Privileges::SELECT, OWNER);
        acl.grant(READER, Privileges::SELECT, STRANGER);
        acl.revoke(READER, Privileges::SELECT, STRANGER);
        assert_eq!(acl.stored_text(), "{10=arwdDxtm/10,16385=r/10}");
        acl.revoke(STRANGER, Privileges::SELECT, OWNER);
        assert_eq!(acl.stored_text(), "{10=arwdDxtm/10,16385=r/10}");
    }

    #[test]
    fn the_owner_may_revoke_from_itself() {
        let mut acl = Acl::default_for(RelationKind::Table, OWNER);
        acl.revoke(OWNER, Privileges::SELECT, OWNER);
        assert_eq!(acl.stored_text(), "{10=awdDxtm/10}");
        assert!(!acl.grants(&[OWNER], Privileges::SELECT));
    }

    #[test]
    fn a_statement_names_the_privileges_that_the_kind_of_relation_has() {
        let letters = |kind, privileges: &[ast::Privilege]| {
            Privileges::named_on(kind, privileges).to_string()
        };
        assert_eq!(
            letters(RelationKind::Table, &[ast::Privilege::All]),
            "arwdDxtm"
        );
        assert_eq!(
            letters(RelationKind::Sequence, &[ast::Privilege::All]),
            "rwU"
        );
        assert_eq!(
            letters(
                RelationKind::Table,
                &[ast::Privilege::Update, ast::Privilege::Select]
            ),
            "rw"
        );
        assert_eq!(
            letters(
                RelationKind::Sequence,
                &[ast::Privilege::Insert, ast::Privilege::Update]
            ),
            "w"
        );
    }

    #[test]
    fn the_list_gives_a_role_its_own_privileges_and_those_of_public() {
        let mut acl = Acl::default_for(RelationKind::Table, OWNER);
        acl.grant(READER, Privileges::SELECT, OWNER);
        acl.grant(PUBLIC_OID, Privileges::INSERT, OWNER);
        assert!(acl.grants(&[READER], Privileges::SELECT | Privileges::INSERT));
        assert!(!acl.grants(&[READER], Privileges::SELECT | Privileges::UPDATE));
        assert!(acl.grants(&[STRANGER], Privileges::INSERT));
        assert!(!acl.grants(&[STRANGER], Privileges::SELECT));
    }

    #[test]
    fn the_list_says_whom_it_gives_privileges() {
        let mut acl = Acl::default_for(RelationKind::Table, OWNER);
        assert!(acl.gives_anything_to(&[OWNER]));
        assert!(acl.grants(&[OWNER], Privileges::SELECT));
        assert!(!acl.gives_anything_to(&[READER]));
        assert!(!acl.grants(&[READER], Privileges::SELECT));
        acl.grant(READER, Privileges::SELECT, OWNER);
        assert!(acl.gives_anything_to(&[READER]));
        assert!(acl.grants(&[READER], Privileges::SELECT));
        assert!(!acl.gives_anything_to(&[STRANGER]));
        acl.grant(PUBLIC_OID, Privileges::SELECT, OWNER);
        assert!(acl.gives_anything_to(&[STRANGER]));
        assert!(acl.grants(&[STRANGER], Privileges::SELECT));
    }

    #[test]
    fn a_new_owner_takes_the_old_owners_place() {
        let mut acl = Acl::default_for(RelationKind::Table, OWNER);
        acl.grant(READER, Privileges::SELECT, OWNER);
        acl.grant(STRANGER, Privileges::SELECT, OWNER);
        acl.change_owner(OWNER, STRANGER);
        assert_eq!(acl.stored_text(), "{16386=arwdDxtm/16386,16385=r/16386}");
    }

    #[test]
    fn the_stored_form_round_trips() {
        for text in [
            "{}",
            "{10=arwdDxtm/10}",
            "{10=arwdDxtm/10,16385=r/10,=r/10}",
            "{16385=rwU/16385}",
        ] {
            let acl = Acl::parse(text).unwrap_or_else(|| panic!("{text} does not parse"));
            assert_eq!(acl.stored_text(), text);
        }
    }

    #[test]
    fn names_are_quoted_as_postgresql_quotes_them() {
        let mut acl = Acl::default_for(RelationKind::Table, STRANGER);
        acl.grant(READER, Privileges::SELECT, STRANGER);
        assert_eq!(
            acl.display_text(&names),
            "{\"\\\"my role\\\"=arwdDxtm/\\\"my role\\\"\",\"reader=r/\\\"my role\\\"\"}"
        );
        assert_eq!(acl_role_name("Bob"), "Bob");
        assert_eq!(acl_role_name("say \"hi\""), "\"say \"\"hi\"\"\"");
    }

    #[test]
    fn malformed_text_does_not_parse() {
        for text in [
            "",
            "10=r/10",
            "{10=r}",
            "{10=q/10}",
            "{reader=r/10}",
            "{10=r/postgres}",
            "{\"unterminated=r/10}",
        ] {
            assert!(Acl::parse(text).is_none(), "{text} parses");
        }
    }

    #[test]
    fn the_shown_form_reads_back_with_role_names() {
        let oid_of = |name: &str| match name {
            "postgres" => Some(OWNER),
            "reader" => Some(READER),
            "my role" => Some(STRANGER),
            _ => None,
        };
        let mut acl = Acl::default_for_owner(OWNER, Privileges::SCHEMA);
        acl.grant(READER, Privileges::USAGE, OWNER);
        acl.grant(STRANGER, Privileges::CREATE, OWNER);
        acl.grant(PUBLIC_OID, Privileges::USAGE, OWNER);
        let text = acl.display_text(&names);
        assert_eq!(
            text,
            "{postgres=UC/postgres,reader=U/postgres,\"\\\"my role\\\"=C/postgres\",=U/postgres}"
        );
        assert_eq!(Acl::parse_display(&text, &oid_of), Some(acl));
        for text in [
            "{nobody=U/postgres}",
            "{postgres=U/nobody}",
            "{\"\\\"my role=U/postgres\"}",
            "{\"\\\"my role\\\"x=U/postgres\"}",
        ] {
            assert!(Acl::parse_display(text, &oid_of).is_none(), "{text} parses");
        }
    }

    #[test]
    fn a_statement_names_the_privileges_that_a_schema_has() {
        let letters = |privileges: &[ast::Privilege]| {
            Privileges::named_of(Privileges::SCHEMA, privileges).to_string()
        };
        assert_eq!(letters(&[ast::Privilege::All]), "UC");
        assert_eq!(letters(&[ast::Privilege::Create]), "C");
        assert_eq!(
            letters(&[ast::Privilege::Usage, ast::Privilege::Select]),
            "U"
        );
        assert_eq!(
            Privileges::named_on(RelationKind::Table, &[ast::Privilege::Create]).to_string(),
            ""
        );
    }

    #[test]
    fn grants_combines_the_privileges_of_several_roles() {
        let mut acl = Acl::default_for(RelationKind::Table, OWNER);
        acl.grant(READER, Privileges::SELECT, OWNER);
        acl.grant(STRANGER, Privileges::UPDATE, OWNER);

        assert!(acl.grants(&[READER, STRANGER], Privileges::SELECT | Privileges::UPDATE));
        assert!(!acl.grants(&[READER], Privileges::SELECT | Privileges::UPDATE));
        assert!(acl.gives_anything_to(&[OWNER - 1, STRANGER]));
        assert!(!acl.gives_anything_to(&[]));
    }
}
