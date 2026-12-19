//! Which type a name means: a built-in type, or a type that a user made in a
//! namespace.

use crate::namespace::{demangle_name, mangle_name, NamespaceId};

/// The key of a type: for a type of a namespace, its mangled name.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TypeKey {
    namespace: Option<NamespaceId>,
    name: String,
}

impl TypeKey {
    pub fn new(namespace: NamespaceId, name: &str) -> Self {
        Self {
            namespace: Some(namespace),
            name: name.to_string(),
        }
    }

    /// Reads the text of a key, which may be quoted.
    pub fn parse(text: &str) -> Self {
        let text = crate::util::dequote(text);
        match demangle_name(true, &text) {
            (namespace, name) if !namespace.is_root() => Self::new(namespace, name),
            _ => Self {
                namespace: None,
                name: text,
            },
        }
    }

    pub fn namespace(&self) -> Option<NamespaceId> {
        self.namespace
    }

    /// The name that a user wrote, without the prefix of a namespace.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The text that the registry of types finds the type by.
    pub(super) fn registry_key(&self) -> String {
        self.to_string().to_lowercase()
    }
}

impl std::fmt::Display for TypeKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.namespace {
            Some(namespace) => f.write_str(&mangle_name(namespace, &self.name)),
            None => f.write_str(&self.name),
        }
    }
}

/// The name that a user wrote for the type whose key has the text `text`.
pub fn display_name_of_key(text: &str) -> String {
    TypeKey::parse(text).name
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_is_written_with_its_namespace_and_read_back() {
        let key = TypeKey::new(NamespaceId::new(3), "color");
        assert_eq!(key.to_string(), "__turso_ns3_color");
        assert_eq!(TypeKey::parse(&key.to_string()), key);
        assert_eq!(key.namespace(), Some(NamespaceId::new(3)));
        assert_eq!(key.name(), "color");
    }

    #[test]
    fn a_key_with_the_root_namespace_id_names_a_built_in_type() {
        let key = TypeKey::parse("__turso_ns0_color");
        assert_eq!(key.namespace(), None);
        assert_eq!(key.name(), "__turso_ns0_color");
    }

    #[test]
    fn a_key_keeps_underscores_digits_and_spaces_of_the_name() {
        let key = TypeKey::new(NamespaceId::new(12), "my_type 2");
        assert_eq!(TypeKey::parse(&key.to_string()), key);
    }

    #[test]
    fn a_quoted_key_is_read_inside_its_quotes_and_keeps_its_case() {
        let key = TypeKey::parse("\"__turso_ns3_My Type\"");
        assert_eq!(key.namespace(), Some(NamespaceId::new(3)));
        assert_eq!(key.name(), "My Type");
        assert_eq!(key.registry_key(), "__turso_ns3_my type");
    }

    #[test]
    fn text_without_the_prefix_names_a_built_in_type() {
        for text in ["void", "int4", "__turso_t", "__turso_nsx_t", "__turso_ns"] {
            let key = TypeKey::parse(text);
            assert_eq!(key.namespace(), None, "{text}");
            assert_eq!(key.name(), text, "{text}");
            assert_eq!(key.to_string(), text, "{text}");
        }
    }

    #[test]
    fn the_name_a_user_wrote_is_read_from_a_key_or_a_quoted_key() {
        assert_eq!(display_name_of_key("__turso_ns1_color"), "color");
        assert_eq!(display_name_of_key("\"__turso_ns1_My Type\""), "My Type");
        assert_eq!(display_name_of_key("color"), "color");
        assert_eq!(display_name_of_key("\"Color\""), "Color");
    }
}
