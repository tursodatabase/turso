// PostgreSQL 18.6 analyze.c, parse_clause.c, parse_expr.c and parse_target.c.
// See licenses/postgres-license.md.
use super::*;
use std::collections::BTreeSet;

/// Column indexes of simple GROUP BY keys, by relation.
type CommonGroupColumns = BTreeSet<(usize, usize)>;

impl Typer<'_> {
    pub(super) fn whole_row(
        &self,
        r: &Relation,
        depth: usize,
        relation: usize,
    ) -> Result<TypedExpr> {
        self.node(
            Kind::Column {
                depth,
                relation,
                column: usize::MAX,
            },
            if r.row_type == 0 {
                RECORDOID
            } else {
                i64::from(r.row_type)
            },
            vec![],
        )
    }

    pub(super) fn bound_column(
        &self,
        c: &Column,
        depth: usize,
        relation: usize,
        column: usize,
    ) -> Result<TypedExpr> {
        let mut e = self.node(
            Kind::Column {
                depth,
                relation,
                column,
            },
            i64::from(c.ty.id.0),
            vec![],
        )?;
        e.ty = c.ty;
        e.collation = c.collation;
        Ok(e)
    }
}
