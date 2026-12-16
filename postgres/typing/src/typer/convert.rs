// PostgreSQL 18.6 parse_type.c, parse_param.c and parse_coerce.c.
// See licenses/postgres-license.md.
use super::*;

impl Typer<'_> {
    pub(super) fn named_type(&self, name: &ast::Type) -> Result<DialectType> {
        let parts = name.name.split('\0').collect::<Vec<_>>();
        let oid = match parts.as_slice() {
            [n] => self.catalog.type_oid(n),
            [ns, n] => self.catalog.qualified_type(self.namespace(ns)?, n),
            _ => return Err(reject("42601", "type name")),
        }
        .ok_or_else(|| reject("42704", "type name"))?;
        let oid = i64::from(oid);
        let mut result = ty(if name.is_array() {
            self.array_type(oid)?
        } else {
            oid
        });
        if let Some(size) = &name.size {
            let (a, b) = match size {
                ast::TypeSize::MaxSize(a) => (modifier(a)?, None),
                ast::TypeSize::TypeSize(a, b) => (modifier(a)?, Some(modifier(b)?)),
            };
            let base = match get_element_type(self.catalog, oid) {
                0 => oid,
                e => e,
            };
            // PostgreSQL typmodin functions in numeric.c, varchar.c,
            // varbit.c, date.c and timestamp.c.
            let invalid = || reject("22023", "type modifier");
            let allowed = match base {
                1700 => {
                    let scale = b.unwrap_or(0);
                    if !(1..=1000).contains(&a) || !(-1000..=1000).contains(&scale) {
                        return Err(invalid());
                    }
                    ((a << 16) | (scale & 0x7ff)) + 4
                }
                1042 | 1043 if b.is_none() && (1..=10_485_760).contains(&a) => a + 4,
                1560 | 1562 if b.is_none() && (1..=83_886_080).contains(&a) => a,
                1083 | 1114 | 1184 | 1266 if b.is_none() && a >= 0 => a.min(6),
                1186 if b.unwrap_or(0) >= 0 => match b {
                    None if a == 0x7fff => -1,
                    _ => (a << 16) | b.map_or(0xffff, |p| p.min(6)),
                },
                1042 | 1043 | 1560 | 1562 | 1083 | 1114 | 1184 | 1266 | 1186 => {
                    return Err(invalid())
                }
                _ => return Err(reject("42601", "type does not accept modifiers")),
            };
            result.modifier = TypeMod(allowed);
        }
        Ok(result)
    }
}

fn modifier(expr: &Expr) -> Result<i32> {
    match expr {
        Expr::Literal(Literal::Numeric(n)) => {
            n.parse().map_err(|_| reject("22003", "modifier range"))
        }
        Expr::Unary(ast::UnaryOperator::Negative, n) => modifier(n)?
            .checked_neg()
            .ok_or_else(|| reject("22003", "modifier range")),
        _ => Err(reject("42601", "modifier")),
    }
}
