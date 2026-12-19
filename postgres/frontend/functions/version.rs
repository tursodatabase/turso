//! Port of `src/backend/utils/adt/version.c`: `version()`.

use turso_core::{Result, Value};

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{ereport, ERRCODE_FEATURE_NOT_SUPPORTED};
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![pgsql_version];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// The C function returns `PG_VERSION_STR`, a text that the build of
/// PostgreSQL makes:
/// `PostgreSQL <PG_VERSION> on <host>, compiled by <compiler>, <n>-bit`.
/// `PG_VERSION` is also the value of the setting `server_version`.
// FIXME(pg-version): this module has no version of PostgreSQL of its own,
// and no name of the platform and the compiler of the server. The port
// takes the version from the setting `server_version` of the session, so
// that `version()` and `SHOW server_version` agree, and leaves out the
// part from ` on `. It refuses when the session has no such setting. A
// method of `Session` that gives the whole text replaces this.
fn pgsql_version(call: &Call<'_>) -> Result<Value> {
    let Some(pg_version) = call.session().setting("server_version") else {
        return Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "version() is not supported without the setting server_version",
        ));
    };
    Ok(datum::text(format!("PostgreSQL {pg_version}")))
}

#[cfg(test)]
mod tests {
    use crate::functions::call::{oid_function_call, Site};
    use crate::functions::datum;
    use crate::functions::session::FixedSession;
    use crate::functions::tests::{error_of, row_of};

    /// On the server `show server_version` gives
    /// `18.7 (Debian 18.7-1.pgdg13+5)`, and `select version()` gives
    /// `PostgreSQL 18.7 (Debian 18.7-1.pgdg13+5) on
    /// aarch64-unknown-linux-gnu, compiled by gcc (Debian 14.2.0-19)
    /// 14.2.0, 64-bit`. The port gives the part before ` on `.
    #[test]
    fn version_starts_with_the_server_version() {
        let session =
            FixedSession::default().set("server_version", "18.7 (Debian 18.7-1.pgdg13+5)");
        assert_eq!(
            oid_function_call(row_of("pgsql_version").oid, &Site::DIRECT, &session, &[]).unwrap(),
            datum::text("PostgreSQL 18.7 (Debian 18.7-1.pgdg13+5)")
        );
    }

    #[test]
    fn version_needs_the_setting() {
        assert_eq!(
            error_of("pgsql_version", &[]),
            (
                "0A000",
                "version() is not supported without the setting server_version".to_string()
            )
        );
    }
}
