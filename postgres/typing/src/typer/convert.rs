// PostgreSQL 18.6 parse_type.c, parse_param.c and parse_coerce.c.
// See licenses/postgres-license.md.
use super::*;
use resolve::coerce::{find_coercion_pathway, CoercionPathType};
use resolve::ArgCoercion;

impl Typer<'_> {
    /// Resolve the target before the operand (transformTypeCast).
    pub(super) fn cast(
        &self,
        operand: &mut Expr,
        name: &ast::Type,
    ) -> Result<(TypedExpr, DialectType)> {
        let target = self.named_type(name)?;
        let base = self.base(i64::from(target.id.0))?;
        let array = if get_element_type(self.catalog, base) != 0 {
            self.array_input(operand, Some((base, target.modifier.0)))?
        } else {
            None
        };
        let input = match array {
            Some(value) => value,
            None => self.typed(operand)?,
        };
        let source = input.coercion_source(target);
        Ok((self.convert(input, target, Coercion::Explicit)?, source))
    }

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

    pub(super) fn common(&self, items: &[TypedExpr], context: &str) -> Result<i64> {
        let types = items.iter().map(TypedExpr::oid).collect::<Vec<_>>();
        self.common_types(&types, context)
    }

    pub(super) fn common_types(&self, types: &[i64], context: &str) -> Result<i64> {
        if types.is_empty() {
            return Err(reject("42804", "common type"));
        }
        resolve::generic::select_common_type(self.catalog, types)?.map_err(|(a, b)| {
            reject(
                "42804",
                format!(
                    "{context} types {} and {} cannot be matched",
                    self.catalog.format_type_name(a),
                    self.catalog.format_type_name(b)
                ),
            )
        })
    }

    pub(super) fn convert_common(
        &self,
        value: TypedExpr,
        target: i64,
        context: &str,
    ) -> Result<TypedExpr> {
        let source = value.oid();
        self.convert(value, ty(target), Coercion::Implicit)
            .map_err(|e| match e {
                Error::Rejected(ref reason) if reason.sqlstate() == "42846" => reject(
                    "42846",
                    format!(
                        "{context} could not convert type {} to {}",
                        self.catalog.format_type_name(source),
                        self.catalog.format_type_name(target)
                    ),
                ),
                _ => e,
            })
    }

    pub(super) fn boolean_argument(&self, expr: &mut Expr, name: &str) -> Result<TypedExpr> {
        let input = self.typed(expr)?;
        let source = input.oid();
        self.boolean(input).map_err(|e| match e {
            Error::Rejected(ref reason) if reason.sqlstate() == "42804" => reject(
                "42804",
                format!(
                    "argument of {name} must be type boolean, not type {}",
                    self.catalog.format_type_name(source)
                ),
            ),
            _ => e,
        })
    }

    pub(super) fn boolean(&self, e: TypedExpr) -> Result<TypedExpr> {
        self.specific_type(e, 16)
    }

    // coerce_to_specific_type applies assignment casts and requires a scalar.
    pub(super) fn specific_type(&self, e: TypedExpr, oid: i64) -> Result<TypedExpr> {
        let e = self.convert(e, ty(oid), Coercion::Assignment)?;
        if e.has_set() {
            return Err(reject("42804", "expected scalar"));
        }
        Ok(e)
    }

    pub(super) fn output(&self, e: TypedExpr) -> Result<TypedExpr> {
        if e.oid() == UNKNOWNOID {
            self.convert(e, ty(25), Coercion::Implicit)
        } else {
            Ok(e)
        }
    }

    pub(super) fn convert(
        &self,
        mut input: TypedExpr,
        target: DialectType,
        context: Coercion,
    ) -> Result<TypedExpr> {
        let from = input.oid();
        let to = i64::from(target.id.0);
        // A written cast to varchar drops the length of varchar(n).
        // Common-type selection keeps it when the type already matches.
        if input.ty == target
            || (from == to && target.modifier == TypeMod::NONE && context != Coercion::Explicit)
        {
            return Ok(input);
        }
        // coerce_to_target_type strips COLLATE before converting an unknown.
        if input.kind == Kind::Collate {
            let value = self.convert(input.children.remove(0), target, context)?;
            if self.type_row(to)?.collation == 0 {
                return Ok(value);
            }
            let mut collated = self.node(Kind::Collate, to, vec![value])?;
            collated.collation = input.collation;
            collated.explicit = true;
            collated.ty = target;
            return Ok(collated);
        }
        // coerce_record_to_complex checks each non-dropped attribute.
        if from == RECORDOID && self.type_row(to)?.kind == TypeKind::Composite {
            let relation = self
                .relations
                .iter()
                .find(|r| r.row_type == target.id.0)
                .ok_or(Unsupported::TypeName)?;
            let fields = match input.kind {
                Kind::Row => Arc::unwrap_or_clone(input.0).children,
                Kind::Column {
                    depth,
                    relation,
                    column: usize::MAX,
                } => {
                    let table = &self.bound.borrow().tables[&relation].1;
                    table
                        .columns
                        .iter()
                        .enumerate()
                        .map(|(column, c)| self.bound_column(c, depth, relation, column))
                        .collect::<Result<Vec<_>>>()?
                }
                _ => return Err(reject("42846", "record conversion")),
            };
            if fields.len() != relation.columns.len() {
                return Err(reject("42846", "record width"));
            }
            let fields = fields
                .into_iter()
                .zip(&relation.columns)
                .map(|(value, column)| self.convert(value, column.ty, context))
                .collect::<Result<_>>()?;
            return self.node(Kind::Row, to, fields);
        }
        if to == INTERNALOID {
            return Err(reject("42846", "internal coercion"));
        }
        // An unknown field of a row has no literal to read. Like other
        // expressions it needs a cast path, which can depend on context.
        let coercion =
            if from == UNKNOWNOID && matches!(input.kind, Kind::Constant(_) | Kind::Parameter(_)) {
                match &input.kind {
                    Kind::Parameter(index) => {
                        let mut params = self.params.borrow_mut();
                        let slot = params
                            .get_mut(index)
                            .expect("parameter seen in this statement");
                        if *slot != UNKNOWNOID as u32 && *slot != target.id.0 {
                            return Err(reject("42P08", "parameter inferred twice"));
                        }
                        *slot = target.id.0;
                        input.ty = ty(to);
                        input.collation = self.type_row(to)?.collation;
                        if target.modifier == TypeMod::NONE {
                            return Ok(input);
                        }
                        ArgCoercion::Relabel
                    }
                    Kind::Constant(value) => {
                        let base = self.base(to)?;
                        let row = self.type_row(base)?;
                        // The non-strict pseudotype input functions in
                        // pseudotypes.c reject even a NULL constant.
                        if row.kind == TypeKind::Pseudo && !row.input_strict {
                            return Err(reject("0A000", "pseudotype input"));
                        }
                        // parse_coerce.c coerce_type reads only unknown constants.
                        // An explicit cast from text is evaluated at execution.
                        if let (Literal::String(text), Some(reader)) = (value, self.read_literal) {
                            let raw = text
                                .strip_prefix('\'')
                                .and_then(|s| s.strip_suffix('\''))
                                .unwrap_or(text);
                            reader
                                .read_literal(base, &raw.replace("''", "'"))
                                .map_err(Error::Rejected)?;
                        }
                        return Ok(self
                            .node(Arc::unwrap_or_clone(input.0).kind, to, vec![])?
                            .with_modifier(target.modifier.0));
                    }
                    _ => unreachable!(),
                }
            } else {
                match find_coercion_pathway(self.catalog, to, from, context)? {
                    CoercionPathType::Func(oid) => ArgCoercion::Function(oid),
                    CoercionPathType::RelabelType => ArgCoercion::Relabel,
                    CoercionPathType::CoerceViaIo => ArgCoercion::ViaInputOutput,
                    CoercionPathType::Array => ArgCoercion::Array,
                    CoercionPathType::None if from == UNKNOWNOID => {
                        return Err(reject(
                            "XX000",
                            "unknown expression has no conversion function",
                        ))
                    }
                    CoercionPathType::None
                        if resolve::can_coerce_type(self.catalog, &[from], &[to], context)? =>
                    {
                        ArgCoercion::Relabel
                    }
                    CoercionPathType::None => {
                        if context == Coercion::Assignment {
                            return Err(reject("42804", "coercion"));
                        }
                        return Err(reject(
                            "42846",
                            format!(
                                "cannot cast type {} to {}",
                                self.catalog.format_type_name(from),
                                self.catalog.format_type_name(to)
                            ),
                        ));
                    }
                }
            };
        Ok(self
            .node(Kind::Coerce(coercion), to, vec![input])?
            .with_modifier(target.modifier.0))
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

impl TypedExpr {
    /// Bind reads a parameter in its inferred type before execution. A
    /// literal with the same unknown OID still needs the target input.
    pub fn coercion_source(&self, target: DialectType) -> DialectType {
        if self.oid() == UNKNOWNOID && matches!(self.kind, Kind::Parameter(_)) {
            ty(i64::from(target.id.0))
        } else {
            self.ty
        }
    }
}
