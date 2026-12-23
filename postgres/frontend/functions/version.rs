//! Port of `src/backend/utils/adt/version.c`: `version()`.

use turso_core::{Result, Value};

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::{ports, Port};

pub(super) const PORTS: &[Port] = ports![pgsql_version];

/// The PostgreSQL version that version() and the `server_version` startup
/// parameter of the server give. It is the version in `postgres/version`. A
/// client such as psql chooses the catalog columns that it reads by this
/// version.
pub const SERVER_VERSION: &str = "18.7";

/// The C function returns `PG_VERSION_STR`, a constant that the build of
/// PostgreSQL makes:
/// `PostgreSQL <PG_VERSION> on <host>, compiled by <compiler>, <n>-bit`.
/// The text starts with the version number, because clients match
/// `^PostgreSQL ([\d.]+)`. Here the text names the Turso version in place of
/// the platform and the compiler.
fn pgsql_version(_call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(format!(
        "PostgreSQL {SERVER_VERSION} (Turso v{})",
        env!("CARGO_PKG_VERSION")
    )))
}

#[cfg(test)]
mod tests {
    use crate::functions::datum;
    use crate::functions::tests::run;

    /// The server gives `PostgreSQL 18.7 (Debian 18.7-1.pgdg13+5) on
    /// aarch64-unknown-linux-gnu, compiled by gcc (Debian 14.2.0-19) 14.2.0,
    /// 64-bit`. The port reads no setting.
    #[test]
    fn version_starts_with_the_version_of_postgresql() {
        let version = run("pgsql_version", &[]);
        let prefix = format!("PostgreSQL {} (Turso v", super::SERVER_VERSION);
        assert!(datum::get_text(&version).starts_with(&prefix));
        assert_eq!(
            super::SERVER_VERSION,
            include_str!("../../version").trim(),
            "the version in postgres/version"
        );
    }
}
