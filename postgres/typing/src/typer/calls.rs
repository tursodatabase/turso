// PostgreSQL 18.6 parse_func.c and parse_oper.c. See licenses/postgres-license.md.
use super::*;

impl Typer<'_> {
    pub(super) fn namespace(&self, name: &str) -> Result<i64> {
        self.catalog
            .namespace(name)
            .ok_or_else(|| reject("3F000", format!("schema \"{name}\" does not exist")))
    }
}
