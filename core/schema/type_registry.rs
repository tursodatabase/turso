//! The types of a schema.

use super::TypeDef;
use crate::alloc::{TryClone, TryReserveError};
use crate::sync::Arc;
use rustc_hash::FxHashMap as HashMap;
use std::borrow::Borrow;
use std::hash::Hash;

/// The types of a schema, by key (see `type_registry_key`).
#[derive(Debug, Default)]
pub struct TypeRegistry {
    types: HashMap<String, Arc<TypeDef>>,
}

impl TypeRegistry {
    pub fn get(&self, key: &str) -> Option<&Arc<TypeDef>> {
        self.types.get(key)
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.types.contains_key(key)
    }

    pub fn is_empty(&self) -> bool {
        self.types.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&String, &Arc<TypeDef>)> {
        self.types.iter()
    }

    pub fn values(&self) -> impl Iterator<Item = &Arc<TypeDef>> {
        self.types.values()
    }

    pub(crate) fn values_mut(&mut self) -> impl Iterator<Item = &mut Arc<TypeDef>> {
        self.types.values_mut()
    }

    pub(crate) fn insert(&mut self, key: String, type_def: Arc<TypeDef>) {
        self.types.insert(key, type_def);
    }

    pub(crate) fn remove(&mut self, key: &str) {
        self.types.remove(key);
    }
}

impl<Q> std::ops::Index<&Q> for TypeRegistry
where
    String: Borrow<Q>,
    Q: Hash + Eq + ?Sized,
{
    type Output = Arc<TypeDef>;

    fn index(&self, key: &Q) -> &Self::Output {
        &self.types[key]
    }
}

impl TryClone for TypeRegistry {
    type Error = TryReserveError;

    fn try_clone(&self) -> Result<Self, Self::Error> {
        Ok(Self {
            types: self.types.try_clone()?,
        })
    }
}
