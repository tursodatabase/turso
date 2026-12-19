//! The types of a schema: the built-in types that a dialect registers, and the
//! types that users make.

use super::TypeDef;
use crate::alloc::{TryClone, TryReserveError};
use crate::namespace::NamespaceId;
use crate::sync::Arc;
use rustc_hash::FxHashMap as HashMap;
use std::borrow::Borrow;
use std::collections::hash_map::Entry;
use std::hash::Hash;

/// The types of a schema, by key (see `type_registry_key`).
#[derive(Debug, Default)]
pub struct TypeRegistry {
    builtin: HashMap<String, Arc<TypeDef>>,
    user: HashMap<String, Arc<TypeDef>>,
}

impl TypeRegistry {
    pub fn get(&self, key: &str) -> Option<&Arc<TypeDef>> {
        self.user.get(key).or_else(|| self.builtin.get(key))
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.get(key).is_some()
    }

    pub fn is_empty(&self) -> bool {
        self.builtin.is_empty() && self.user.is_empty()
    }

    /// Every type under every key it has, the built-in types first.
    pub fn iter(&self) -> impl Iterator<Item = (&String, &Arc<TypeDef>)> {
        self.builtin.iter().chain(self.user.iter())
    }

    pub fn values(&self) -> impl Iterator<Item = &Arc<TypeDef>> {
        self.iter().map(|(_, type_def)| type_def)
    }

    /// The types that users made, under their keys.
    pub(crate) fn user_types(&self) -> impl Iterator<Item = (&String, &Arc<TypeDef>)> {
        self.user.iter()
    }

    pub fn builtin_get(&self, key: &str) -> Option<&Arc<TypeDef>> {
        self.builtin.get(key)
    }

    /// The types that users made in `namespace`.
    pub fn types_of(&self, namespace: NamespaceId) -> impl Iterator<Item = &Arc<TypeDef>> {
        self.user
            .values()
            .filter(move |type_def| type_def.namespace() == Some(namespace))
    }

    pub(super) fn builtin_values_mut(&mut self) -> impl Iterator<Item = &mut Arc<TypeDef>> {
        self.builtin.values_mut()
    }

    pub(super) fn insert_builtin(&mut self, key: String, type_def: Arc<TypeDef>) {
        self.user.remove(&key);
        self.builtin.insert(key, type_def);
    }

    /// Adds a type that a user made, replacing the type under the same key.
    pub(super) fn insert_user(&mut self, key: String, type_def: Arc<TypeDef>) {
        self.builtin.remove(&key);
        self.user.insert(key, type_def);
    }

    /// Gives `key` a new definition of the type it names.
    pub(crate) fn replace(&mut self, key: String, type_def: Arc<TypeDef>) {
        match self.user.entry(key) {
            Entry::Occupied(mut entry) => {
                entry.insert(type_def);
            }
            Entry::Vacant(entry) => {
                self.builtin.insert(entry.into_key(), type_def);
            }
        }
    }

    pub(crate) fn remove(&mut self, key: &str) {
        if self.user.remove(key).is_none() {
            self.builtin.remove(key);
        }
    }
}

impl<Q> std::ops::Index<&Q> for TypeRegistry
where
    String: Borrow<Q>,
    Q: Hash + Eq + ?Sized,
{
    type Output = Arc<TypeDef>;

    fn index(&self, key: &Q) -> &Self::Output {
        self.user
            .get(key)
            .or_else(|| self.builtin.get(key))
            .expect("the key names a registered type")
    }
}

impl TryClone for TypeRegistry {
    type Error = TryReserveError;

    fn try_clone(&self) -> Result<Self, Self::Error> {
        Ok(Self {
            builtin: self.builtin.try_clone()?,
            user: self.user.try_clone()?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn type_def(name: &str) -> Arc<TypeDef> {
        Arc::new(TypeDef::from_domain(
            name,
            "integer",
            false,
            &[],
            None,
            format!("CREATE DOMAIN {name} AS integer"),
        ))
    }

    fn names(registry: &TypeRegistry) -> Vec<String> {
        let mut names: Vec<String> = registry.iter().map(|(key, _)| key.clone()).collect();
        names.sort();
        names
    }

    #[test]
    fn a_user_type_replaces_a_built_in_type_with_the_same_key() {
        let mut registry = TypeRegistry::default();
        registry.insert_builtin("t".to_string(), type_def("builtin_t"));
        registry.insert_user("t".to_string(), type_def("user_t"));
        assert_eq!(names(&registry), ["t"]);
        assert_eq!(registry["t"].name, "user_t");
        assert!(registry.builtin_get("t").is_none());
    }

    #[test]
    fn a_built_in_type_replaces_a_user_type_with_the_same_key() {
        let mut registry = TypeRegistry::default();
        registry.insert_user("t".to_string(), type_def("user_t"));
        registry.insert_builtin("t".to_string(), type_def("builtin_t"));
        assert_eq!(names(&registry), ["t"]);
        assert_eq!(registry["t"].name, "builtin_t");
        assert_eq!(registry.user_types().count(), 0);
    }

    #[test]
    fn user_types_lists_only_the_types_that_users_made() {
        let mut registry = TypeRegistry::default();
        registry.insert_builtin("a".to_string(), type_def("a"));
        registry.insert_user("b".to_string(), type_def("b"));
        let user: Vec<_> = registry.user_types().map(|(key, _)| key.as_str()).collect();
        assert_eq!(user, ["b"]);
        assert_eq!(names(&registry), ["a", "b"]);
        assert!(!registry.is_empty());
    }

    #[test]
    fn replace_keeps_the_type_in_the_map_that_has_it() {
        let mut registry = TypeRegistry::default();
        registry.insert_builtin("a".to_string(), type_def("a"));
        registry.insert_user("b".to_string(), type_def("b"));
        registry.replace("a".to_string(), type_def("a2"));
        registry.replace("b".to_string(), type_def("b2"));
        assert_eq!(registry.builtin_get("a").unwrap().name, "a2");
        assert_eq!(registry.user_types().next().unwrap().1.name, "b2");
    }

    #[test]
    fn remove_removes_from_either_map() {
        let mut registry = TypeRegistry::default();
        registry.insert_builtin("a".to_string(), type_def("a"));
        registry.insert_user("b".to_string(), type_def("b"));
        registry.remove("a");
        registry.remove("b");
        assert!(registry.is_empty());
    }

    #[test]
    fn a_clone_has_both_maps() {
        let mut registry = TypeRegistry::default();
        registry.insert_builtin("a".to_string(), type_def("a"));
        registry.insert_user("b".to_string(), type_def("b"));
        let cloned = registry.try_clone().unwrap();
        assert_eq!(names(&cloned), ["a", "b"]);
        assert_eq!(cloned.user_types().count(), 1);
    }

    #[test]
    fn types_of_two_namespaces_with_the_same_name_are_two_types() {
        let mut registry = TypeRegistry::default();
        for name in ["__turso_ns1_color", "__turso_ns3_color"] {
            registry.insert_user(type_def(name).registry_key(), type_def(name));
        }
        assert_eq!(registry.user_types().count(), 2);
        assert_eq!(
            registry["__turso_ns1_color"].namespace(),
            Some(NamespaceId::new(1))
        );
        assert_eq!(
            registry["__turso_ns3_color"].namespace(),
            Some(NamespaceId::new(3))
        );
        assert!(registry.get("color").is_none());
    }

    #[test]
    fn types_of_lists_the_types_of_one_namespace() {
        let mut registry = TypeRegistry::default();
        for name in ["__turso_ns1_a", "__turso_ns1_b", "__turso_ns2_c"] {
            registry.insert_user(type_def(name).registry_key(), type_def(name));
        }
        registry.insert_builtin("d".to_string(), type_def("d"));
        let mut names: Vec<_> = registry
            .types_of(NamespaceId::new(1))
            .map(|type_def| type_def.display_name().to_string())
            .collect();
        names.sort();
        assert_eq!(names, ["a", "b"]);
    }

    #[test]
    fn a_type_def_reads_its_key_from_its_name() {
        let quoted = type_def("\"__turso_ns3_My Type\"");
        assert_eq!(quoted.namespace(), Some(NamespaceId::new(3)));
        assert_eq!(quoted.display_name(), "My Type");
        assert_eq!(quoted.registry_key(), "__turso_ns3_my type");
        let bare = type_def("color");
        assert_eq!(bare.namespace(), None);
        assert_eq!(bare.display_name(), "color");
    }
}
