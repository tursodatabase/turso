//! The lookups in the extensions that this build has.

use turso_pg_catalog::{Oid, PgProc};

use crate::functions::extension::EXTENSIONS;
use crate::functions::Extension;

/// The extension called `name`.
pub(crate) fn extension(name: &str) -> Option<&'static Extension> {
    EXTENSIONS.iter().find(|extension| extension.name == name)
}

/// The member that a stored row of language `c` stands for in this build.
pub(crate) fn member(
    library: &str,
    symbol: &str,
    argument_types: &[Oid],
) -> Option<&'static PgProc> {
    EXTENSIONS
        .iter()
        .flat_map(|extension| extension.members)
        .find(|member| {
            member.probin == Some(library)
                && member.prosrc == symbol
                && member.proargtypes == argument_types
        })
}
