//! The operators of PostgreSQL's `pg_operator` that the frontend has, and
//! the refusal of an operator that has no row for the types of its operands.

use crate::casts::{converts_to_text, resolve, wraps_negative_integers, CastType};
use crate::catalog::{pg_type_category, pg_type_name, pg_type_oid};
use crate::error::{sqlstate_error, sqlstate_error_with_hint};
use crate::functions::{built_in_input_error, format_type, undefined_operator_of};
use crate::pg_type::{
    built_in_array_element, built_in_type, type_input, DateOperator, FloatOperator, FloatType,
    IntegerOperator, IntegerType, IntervalOperator,
};
use turso_core::ast;
use turso_core::dialect::{
    CastContext, ChosenFunction, ChosenOperator, EngineType, FunctionChoice, OperandType,
    OperatorChoice, OperatorFunction,
};
use turso_core::types::Type as _;
use turso_core::{LimboError, Result};
use turso_pg_catalog::errcodes::{
    ERRCODE_AMBIGUOUS_FUNCTION, ERRCODE_CANNOT_COERCE, ERRCODE_DATATYPE_MISMATCH,
    ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INVALID_TEXT_REPRESENTATION,
    ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
};

/// A row of `pg_operator`. A type is the `oid` of its `pg_type` row, and
/// `left` is `NONE` for a prefix operator.
pub(crate) struct Operator {
    pub(crate) oid: i64,
    pub(crate) name: &'static str,
    pub(crate) left: i64,
    pub(crate) right: i64,
    pub(crate) result: i64,
    pub(crate) commutator: i64,
    pub(crate) negator: i64,
    pub(crate) can_merge: bool,
    pub(crate) can_hash: bool,
}

/// PostgreSQL's choice of an operator named `op` for operands of these types
/// (`oper_select` in parse_oper.c), as far as the rows of `OPERATORS` decide
/// it:
///
/// 1. An operand has a type that `CHECKED_TYPES` does not name, or has no
///    type at all: the engine runs its own operator. The same holds for an
///    operator that is not a comparison when an operand is json or jsonb,
///    but for `jsonb - x`, which `jsonb_operator_choice` decides.
/// 2. The operator is not a comparison and an operand is of a type in
///    `OPERATORS_RUN_BY_CORE`: the operator signatures of that type in core
///    decide whether the operator exists. The rows are not asked.
/// 3. No row can take the operands: the operator is refused with 42883.
/// 4. A string literal is next to an operand of a number type, and a row
///    takes two operands of that type: the literal is read as that type.
/// 5. An operand is of type bytea: the row of bytea takes the operands, and a
///    string literal is read as bytea. A comparison runs in the engine, and
///    `||` runs the function of the row (`byteacat`).
/// 6. An operand is of type macaddr or macaddr8: the row of the type takes the
///    operands, and a string literal is read as the type. An operand of
///    another type finds no operator.
/// 7. Otherwise the engine runs its own operator.
///
/// `~~` is LIKE, and always has a function of the frontend that runs it: see
/// `choose_like`.
pub(crate) fn choose_operator(op: &str, operands: &[OperandType]) -> Result<OperatorChoice> {
    let choice = choose_operator_for(op, operands)?;
    if let OperatorChoice::Chosen(chosen) = &choice {
        read_string_literals(operands, chosen)?;
    }
    Ok(choice)
}

fn choose_operator_for(op: &str, operands: &[OperandType]) -> Result<OperatorChoice> {
    check_enum_operands(op, operands)?;
    if matches!(op, "~~" | "~~*") {
        return choose_like(op, operands);
    }
    if let Some(choice) = jsonb_operator_choice(op, operands) {
        return choice;
    }
    if op == "||" {
        if let Some(choice) = enum_concatenation(operands) {
            return Ok(choice);
        }
    }
    let Some(types) = checked_operand_types(operands) else {
        return Ok(OperatorChoice::LeftToTheEngine);
    };
    // FIXME(pg-catalog): `OPERATORS` has the comparisons of jsonb, `jsonb || jsonb` and the rows of `jsonb - x`, which `jsonb_operator_choice` decides, and no other row that takes a json or jsonb operand, where PostgreSQL has rows such as `jsonb -> text` and `jsonb ? text`. Until it has them all, the engine runs every other operator on an operand of these types, and `||` when the engine's text may be a jsonb value.
    let has_json = types
        .iter()
        .flatten()
        .any(|ty| matches!(ty.oid, JSON | JSONB));
    let has_row_of_json = OPERATORS
        .iter()
        .any(|row| row.name == op && (row.left == JSONB || row.right == JSONB));
    if has_json && !COMPARISONS.contains(&op) && (!has_row_of_json || text_is_a_guess(&types)) {
        return Ok(OperatorChoice::LeftToTheEngine);
    }
    // `bytea_operator_choice` decides `||` with a bytea, and refuses it with
    // 42883 when the other operand does not cast to text implicitly.
    let is_bytea_concatenation = op == "||" && has_bytea(&types);
    if !is_run_by_core(op, &types) && !is_bytea_concatenation {
        let oids: Vec<Option<i64>> = types
            .iter()
            .map(|ty| ty.as_ref().map(|ty| ty.oid))
            .collect();
        check_operator(op, &oids, guesses(&types))?;
    }
    if has_bytea(&types) {
        if let Some(choice) = bytea_operator_choice(op, &types) {
            return choice;
        }
    }
    if has_mac_address(&types) {
        if let Some(choice) = mac_address_operator_choice(op, &types) {
            return choice;
        }
    }
    if let Some(choice) = date_and_timestamp_comparison(op, &types) {
        return Ok(choice);
    }
    let is_operator_of_inet = OPERATORS
        .iter()
        .any(|row| row.name == op && (row.left == INET || row.right == INET));
    if has_network(&types) && is_operator_of_inet {
        return network_operator_choice(op, &types);
    }
    // A parameter holds the text it was sent as, and is read as the type of
    // the other operand, as a string literal is.
    // FIXME(pg-catalog): This hand-codes PostgreSQL's rule for an unknown-type parameter next to a typed operand. `choose_list_operator`, `common_type_name`, `parameter_as_the_element` and the translator's `parameter_as_boolean` hand-code the other places, and a typed expression tree replaces all of them.
    let (literal, ty) = match (operands, types.as_slice()) {
        ([OperandType::StringLiteral(literal), _], [_, Some(ty)])
        | ([_, OperandType::StringLiteral(literal)], [Some(ty), _]) => (Some(literal), ty),
        ([OperandType::Untyped, _], [_, Some(ty)]) | ([_, OperandType::Untyped], [Some(ty), _]) => {
            (None, ty)
        }
        _ => {
            let choice = implicit_cast_choice(op, &types)?;
            return Ok(choice.unwrap_or_else(|| operator_function_choice(op, &types)));
        }
    };
    let as_oid;
    let ty = if is_oid_alias(ty.oid) {
        as_oid = Checked {
            oid: OID,
            cast_to: ast::Type {
                namespace: None,
                name: "oid".to_string(),
                size: None,
                array_dimensions: 0,
            },
            engine: None,
        };
        &as_oid
    } else {
        ty
    };
    // The engine reads a literal next to a value of another type as that
    // type already, with the input function of the type.
    if pg_type_category(ty.oid) != Some('N') {
        return Ok(implicit_cast_choice(op, &types)?.unwrap_or(OperatorChoice::LeftToTheEngine));
    }
    let takes_two = |row: &&Operator| row.name == op && row.left == ty.oid && row.right == ty.oid;
    let Some(row) = OPERATORS.iter().find(takes_two) else {
        return Ok(implicit_cast_choice(op, &types)?.unwrap_or(OperatorChoice::LeftToTheEngine));
    };
    if let Some(literal) = literal {
        if is_spelling_left_to_the_engine(literal, ty) {
            return Ok(OperatorChoice::LeftToTheEngine);
        }
        check_number_literal(literal, ty)?;
    }
    // The engine reads a string literal as the type of its operand; a
    // parameter holds the text it was sent as, and is cast.
    let cast_operands = if literal.is_some() {
        vec![]
    } else {
        operands
            .iter()
            .map(|operand| matches!(operand, OperandType::Untyped))
            .collect()
    };
    Ok(OperatorChoice::Chosen(ChosenOperator {
        id: row.oid,
        operands: vec![ty.cast_to.clone(), ty.cast_to.clone()],
        cast_operands,
        function: operator_function(op, &[ty, ty]),
    }))
}

/// Reads each string literal that the chosen operator takes as a type with
/// the INPUT of the type, so that a literal that is not a value of the type
/// fails when the operator is chosen, before an operator above this one is
/// chosen for the result. A literal that the INPUT cannot read yet, such as
/// `now`, is left to the engine.
fn read_string_literals(operands: &[OperandType], chosen: &ChosenOperator) -> Result<()> {
    for (operand, wanted) in operands.iter().zip(&chosen.operands) {
        let OperandType::StringLiteral(literal) = operand else {
            continue;
        };
        if wanted.array_dimensions > 0 {
            continue;
        }
        let input = pg_type_oid(&wanted.name).and_then(crate::pg_type::type_input);
        if let Some(input) = input {
            match input(None, literal) {
                Err(error) if crate::error::sqlstate(&error) != ERRCODE_FEATURE_NOT_SUPPORTED => {
                    return Err(error)
                }
                _ => {}
            }
        }
    }
    Ok(())
}

/// Fails with 42883 when an operand is an enum and the operator has no row for it. An enum has the
/// comparisons with the same enum, and `||` joins it with a text. A string literal
/// or a parameter next to an enum is read as that enum.
///
/// FIXME(pg-catalog): This hand-codes the rows of `pg_operator` with the pseudo-type `anyenum`,
/// whose operands must all be one enum type. `OPERATORS` has no rows for pseudo-types, and
/// `pg_type` of tursopg has none. Rows for `anyenum`, and a lookup that takes the enum of the
/// other operand for it, replace this.
fn check_enum_operands(op: &str, operands: &[OperandType]) -> Result<()> {
    let Some(enum_type) = operands.iter().find_map(|operand| match operand {
        OperandType::Enum(ty) => Some(ty),
        _ => None,
    }) else {
        return Ok(());
    };
    crate::function_choice::refuse_untyped_next_to_enum(&format!("operator {op}"), operands, true)?;
    let only_scalar_enums = operands
        .iter()
        .all(|operand| matches!(operand, OperandType::Enum(ty) if ty.array_dimensions == 0));
    if op == "||" && !only_scalar_enums {
        return Ok(());
    }
    let fits = |operand: &OperandType| match operand {
        OperandType::Enum(ty) => ty.name.eq_ignore_ascii_case(&enum_type.name),
        OperandType::StringLiteral(_)
        | OperandType::Untyped
        | OperandType::Unnamed
        | OperandType::Null => true,
        OperandType::Registered(_) | OperandType::Engine { .. } | OperandType::Record => false,
    };
    if COMPARISONS.contains(&op) && operands.iter().all(fits) {
        return Ok(());
    }
    let names: Vec<String> = operands.iter().map(operand_type_name).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    Err(undefined_operator_of(op, &names))
}

/// The choice of `||` when an operand is an enum next to a text: the enum takes
/// the place of `anynonarray`, and is written as its label, as `anytextcat` and
/// `textanycat` write it.
///
/// FIXME(pg-catalog): This operator path receives a name for an enum.
/// Use the bound operator OID for anynonarray concatenation instead.
fn enum_concatenation(operands: &[OperandType]) -> Option<OperatorChoice> {
    let [left, right] = operands else {
        return None;
    };
    let is_scalar_enum = |operand: &OperandType| matches!(operand, OperandType::Enum(ty) if ty.array_dimensions == 0);
    let is_text = |operand: &OperandType| match operand {
        OperandType::StringLiteral(_) | OperandType::Untyped => true,
        OperandType::Registered(_) => is_string_operand(operand),
        OperandType::Engine {
            ty: EngineType::Text,
            array_dimensions: 0,
        } => true,
        _ => false,
    };
    let enum_is_left = match (is_scalar_enum(left), is_scalar_enum(right)) {
        (true, false) if is_text(right) => true,
        (false, true) if is_text(left) => false,
        _ => return None,
    };
    let text = ast::Type {
        namespace: None,
        name: "text".to_string(),
        size: None,
        array_dimensions: 0,
    };
    Some(OperatorChoice::Chosen(ChosenOperator {
        id: if enum_is_left { 2780 } else { 2779 },
        operands: vec![text.clone(), text],
        cast_operands: vec![enum_is_left, !enum_is_left],
        function: None,
    }))
}

/// The function that runs `ILIKE` for operands of these types, which the translator writes as a call of `~~*`.
pub(crate) fn choose_ilike(operands: &[OperandType]) -> Result<FunctionChoice> {
    let cast_args = match choose_like("~~*", operands)? {
        OperatorChoice::Chosen(chosen) => chosen
            .cast_operands
            .iter()
            .map(|cast| cast.then(text_type))
            .collect(),
        OperatorChoice::LeftToTheEngine => vec![],
    };
    Ok(FunctionChoice::Chosen(ChosenFunction {
        function: None,
        cast_args,
        cast_result: None,
    }))
}

fn text_type() -> ast::Type {
    ast::Type {
        namespace: None,
        name: "text".to_string(),
        size: None,
        array_dimensions: 0,
    }
}

/// The choice of `~~`, which is `LIKE`, and of `~~*`, which is `ILIKE`. The
/// engine's own LIKE ignores case and has no default escape character, so a
/// function of the frontend runs every one: `bytealike` when an operand is
/// bytea, `textlike` for the others, and `~~*` for ILIKE, which keeps the
/// spaces of a bpchar as `bpchariclike` does. The operand
/// types are checked when they are all known.
fn choose_like(op: &str, operands: &[OperandType]) -> Result<OperatorChoice> {
    let mut cast_operands = vec![];
    if let Some(types) = checked_operand_types(operands) {
        if has_bytea(&types) {
            if let Some(choice) = bytea_operator_choice("~~", &types) {
                return choice;
            }
        } else {
            let oids: Vec<Option<i64>> = types
                .iter()
                .map(|ty| ty.as_ref().map(|ty| ty.oid))
                .collect();
            check_operator(op, &oids, guesses(&types))?;
            if let Some(OperatorChoice::Chosen(chosen)) = implicit_cast_choice(op, &types)? {
                cast_operands = chosen.cast_operands;
            }
        }
    }
    let converts = cast_operands.contains(&true);
    let row = OPERATORS
        .iter()
        .find(|row| row.name == op && row.left == TEXT && row.right == TEXT)
        .expect("OPERATORS has the row of the operator for text");
    Ok(OperatorChoice::Chosen(ChosenOperator {
        id: row.oid,
        operands: if converts {
            vec![text_type(), text_type()]
        } else {
            vec![]
        },
        cast_operands: if converts { cast_operands } else { vec![] },
        function: Some(OperatorFunction {
            name: if op == "~~*" { "~~*" } else { "textlike" }.to_string(),
            result: ast::Type {
                namespace: None,
                name: "boolean".to_string(),
                size: None,
                array_dimensions: 0,
            },
        }),
    }))
}

/// FIXME(pg-catalog): This hand-codes how PostgreSQL resolves `-` with a jsonb left operand (`oper_select_candidate` in parse_oper.c): a string literal or a parameter on the right is text, because PostgreSQL prefers the string category for an operand of unknown type, and a text array, an integer or a text picks the row that takes it. It also hand-codes the oprcode of these rows, jsonb_delete. Operand types for arrays, the implicit casts of pg_cast and the function of each row let `choose_operator` resolve these rows as it resolves the others.
/// The choice of `jsonb - x`, or `None` when the operator is not `-` with a
/// jsonb value on the left.
fn jsonb_operator_choice(op: &str, operands: &[OperandType]) -> Option<Result<OperatorChoice>> {
    let [left, right] = operands else {
        return None;
    };
    if op != "-" || !is_jsonb(left) {
        return None;
    }
    Some(jsonb_delete_choice(right))
}

fn is_jsonb(operand: &OperandType) -> bool {
    matches!(operand, OperandType::Registered(ty)
        if ty.array_dimensions == 0 && pg_type_oid(&ty.name) == Some(JSONB))
}

/// The row of `jsonb - right`, which `jsonb_delete` runs: text deletes a key,
/// an integer an element, and a text array several keys. A string literal and
/// a parameter are read as text. A right operand that no row takes is refused
/// with 42883.
fn jsonb_delete_choice(right: &OperandType) -> Result<OperatorChoice> {
    let (right_oid, cast_right) = match right {
        OperandType::StringLiteral(_) => (TEXT, false),
        // FIXME(registered-types): Core gives no type to a parameter and to some function results, such as `count(*)`. Such an operand is cast to text, as PostgreSQL reads a parameter, also one that the server binds as a number. PostgreSQL fails with 42883 for `jsonb - count(*)`, because count(*) is a bigint. A type for each expression replaces this.
        OperandType::Untyped => (TEXT, true),
        // FIXME(registered-types): Core gives no type to NULL, to a scalar subquery and to a column of a subquery that reads a table. Such an operand goes to jsonb_delete as it is, and the function chooses by the value what it deletes: an integer deletes an element. PostgreSQL chooses by the type of the operand. A type for each expression replaces this.
        OperandType::Unnamed | OperandType::Null => (TEXT, false),
        other => match jsonb_delete_right_type(other) {
            Some(oid) => (oid, false),
            None => {
                let name = operand_type_name(other);
                return Err(undefined_operator_of("-", &["jsonb", &name]));
            }
        },
    };
    let row = OPERATORS
        .iter()
        .find(|row| row.name == "-" && row.left == JSONB && row.right == right_oid)
        .expect("OPERATORS has the rows of jsonb - x");
    let jsonb = ast::Type {
        namespace: None,
        name: "jsonb".to_string(),
        size: None,
        array_dimensions: 0,
    };
    let right_type = match right_oid {
        TEXT_ARRAY => ast::Type {
            namespace: None,
            name: "text".to_string(),
            size: None,
            array_dimensions: 1,
        },
        oid => ast::Type {
            namespace: None,
            name: pg_type_name(oid)
                .expect("a row names types of pg_type")
                .to_string(),
            size: None,
            array_dimensions: 0,
        },
    };
    Ok(OperatorChoice::Chosen(ChosenOperator {
        id: row.oid,
        operands: vec![jsonb.clone(), right_type],
        cast_operands: vec![false, cast_right],
        function: Some(OperatorFunction {
            name: "jsonb_delete".to_string(),
            result: jsonb,
        }),
    }))
}

/// The right type of the row of `jsonb - x` that takes `operand`: the type of
/// a row that the type of `operand` casts to implicitly, such as text for a
/// varchar, or text[] for an array whose elements cast to text. `None` when no
/// row takes it.
fn jsonb_delete_right_type(operand: &OperandType) -> Option<i64> {
    let (oid, array_dimensions) = operand_oid(operand)?;
    if array_dimensions > 0 {
        return implicitly_casts(oid, TEXT).then_some(TEXT_ARRAY);
    }
    OPERATORS
        .iter()
        .filter(|row| row.name == "-" && row.left == JSONB && row.right != TEXT_ARRAY)
        .map(|row| row.right)
        .find(|&right| implicitly_casts(oid, right))
}

/// The pg_type oid of the type of `operand`, or of its element type, and the
/// number of its array dimensions.
fn operand_oid(operand: &OperandType) -> Option<(i64, u32)> {
    match operand {
        OperandType::Registered(ty) => Some((pg_type_oid(&ty.name)?, ty.array_dimensions)),
        OperandType::Engine {
            ty,
            array_dimensions,
        } => Some((engine_type_oid(*ty)?, *array_dimensions)),
        _ => None,
    }
}

/// The name of the type of `operand` in an error, as PostgreSQL writes it. An
/// array type has one name, whatever the number of its dimensions.
pub(crate) fn operand_type_name(operand: &OperandType) -> String {
    let (name, array_dimensions) = match operand {
        OperandType::Enum(ty) => {
            return turso_pg_parser::quote_identifier(
                &turso_core::schema::type_key::display_name_of_key(&ty.name),
            )
        }
        // FIXME(pg-catalog): The engine stores a float4, a float8, a money and a numeric without a type modifier as REAL, so a REAL value can be any of them. Core names this type real in its errors, which is the PostgreSQL name of float4, so this does too. A registered type for each of them gives the PostgreSQL name.
        OperandType::Engine {
            ty: EngineType::Real,
            array_dimensions,
        } => ("real".to_string(), *array_dimensions),
        OperandType::Engine {
            ty,
            array_dimensions,
        } => (
            engine_type_oid(*ty)
                .map_or_else(|| ty.sql_name().to_string(), |oid| format_type(oid, None)),
            *array_dimensions,
        ),
        OperandType::Registered(ty) => (
            pg_type_oid(&ty.name).map_or_else(
                || turso_core::schema::type_key::display_name_of_key(&ty.name),
                |oid| format_type(oid, None),
            ),
            ty.array_dimensions,
        ),
        OperandType::Record => return "record".to_string(),
        OperandType::StringLiteral(_)
        | OperandType::Untyped
        | OperandType::Unnamed
        | OperandType::Null => return "unknown".to_string(),
    };
    let brackets = if array_dimensions > 0 { "[]" } else { "" };
    format!("{name}{brackets}")
}

fn has_bytea(types: &[Option<Checked>]) -> bool {
    types.iter().flatten().any(|ty| ty.oid == BYTEA)
}

/// The choice of the operator `op` when an operand is of type bytea:
///
/// - The operands are bytea, or a string literal or parameter: the row of
///   bytea that `op` names takes them, and a string literal is read as bytea.
/// - `||` with an operand that is text, or casts to text implicitly: the
///   bytea is cast to text, and the engine joins the two texts.
/// - Otherwise no row takes the operands: the operator is refused with 42883.
///
/// `None` when bytea has no row for `op` and the operands are only bytea.
fn bytea_operator_choice(op: &str, types: &[Option<Checked>]) -> Option<Result<OperatorChoice>> {
    let [left, right] = types else {
        return None;
    };
    let oids = [left, right].map(|ty| ty.as_ref().map(|ty| ty.oid));
    if oids.iter().flatten().all(|oid| *oid == BYTEA) {
        let row = OPERATORS
            .iter()
            .find(|row| row.name == op && row.left == BYTEA && row.right == BYTEA)?;
        return Some(Ok(bytea_row_choice(row)));
    }
    let bytea_is_left = oids[0] == Some(BYTEA);
    let other = if bytea_is_left { oids[1] } else { oids[0] };
    // FIXME(pg-catalog): Use the selected anynonarray operator and
    // its output function here once this path has the bound OID.
    let joins_text = op == "||" && other.is_some_and(|oid| implicitly_casts(oid, TEXT));
    if !joins_text {
        let names: Vec<String> = oids
            .iter()
            .map(|oid| match oid {
                Some(oid) => format_type(*oid, None),
                None => "unknown".to_string(),
            })
            .collect();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        return Some(Err(undefined_operator_of(op, &names)));
    }
    let text = ast::Type {
        namespace: None,
        name: "text".to_string(),
        size: None,
        array_dimensions: 0,
    };
    Some(Ok(OperatorChoice::Chosen(ChosenOperator {
        id: if bytea_is_left { 2780 } else { 2779 },
        operands: vec![text.clone(), text],
        cast_operands: vec![bytea_is_left, !bytea_is_left],
        function: None,
    })))
}

fn has_mac_address(types: &[Option<Checked>]) -> bool {
    types
        .iter()
        .flatten()
        .any(|ty| matches!(ty.oid, MACADDR | MACADDR8))
}

fn has_network(types: &[Option<Checked>]) -> bool {
    types
        .iter()
        .flatten()
        .any(|ty| matches!(ty.oid, INET | CIDR))
}

/// The choice of a comparison of two different types among date, timestamp and
/// timestamptz: the row of the pair takes the operands, and the engine
/// compares them as the wider type of the two. A date is cast to it. A timestamp
/// and a timestamptz store the same number, because the session time zone is UTC.
///
/// FIXME(pg-catalog): PostgreSQL runs the functions of these rows, such as `date_cmp_timestamp`, which turn an out-of-range date into infinity where the cast fails. The functions of pg_proc replace the casts.
fn date_and_timestamp_comparison(op: &str, types: &[Option<Checked>]) -> Option<OperatorChoice> {
    let is_time_type = |oid: i64| [DATE, TIME, TIMESTAMP, TIMESTAMPTZ, INTERVAL].contains(&oid);
    if !COMPARISONS.contains(&op) {
        return None;
    }
    let (left, right) = match types {
        [Some(left), Some(right)] => (left, right),
        [Some(known), None] | [None, Some(known)] if is_time_type(known.oid) => {
            return same_type_comparison(op, known, types[0].is_none());
        }
        _ => return None,
    };
    if left.oid == right.oid || !is_time_type(left.oid) || !is_time_type(right.oid) {
        return None;
    }
    let row = OPERATORS
        .iter()
        .find(|row| row.name == op && row.left == left.oid && row.right == right.oid)?;
    let common = if left.oid == TIMESTAMPTZ || right.oid == TIMESTAMPTZ {
        TIMESTAMPTZ
    } else {
        TIMESTAMP
    };
    let common_type = ast::Type {
        namespace: None,
        name: pg_type_name(common)
            .expect("a row names types of pg_type")
            .to_string(),
        size: None,
        array_dimensions: 0,
    };
    Some(OperatorChoice::Chosen(ChosenOperator {
        id: row.oid,
        operands: vec![common_type.clone(), common_type],
        cast_operands: vec![left.oid == DATE, right.oid == DATE],
        function: None,
    }))
}

/// The choice of a comparison of a date, a timestamp or an interval with a
/// string literal or a parameter: the row of the type takes the operands, and
/// the other operand is read as the type with its INPUT.
fn same_type_comparison(
    op: &str,
    known: &Checked,
    left_is_unknown: bool,
) -> Option<OperatorChoice> {
    let row = OPERATORS
        .iter()
        .find(|row| row.name == op && row.left == known.oid && row.right == known.oid)?;
    Some(OperatorChoice::Chosen(ChosenOperator {
        id: row.oid,
        operands: vec![known.cast_to.clone(), known.cast_to.clone()],
        cast_operands: vec![left_is_unknown, !left_is_unknown],
        function: None,
    }))
}

/// The choice of the operator `op` when an operand is of type macaddr or
/// macaddr8: the row of the type takes the operands, and a string literal or
/// parameter is read as the type. An operand of another type finds no
/// operator. `None` when the type has no row for `op`.
fn mac_address_operator_choice(
    op: &str,
    types: &[Option<Checked>],
) -> Option<Result<OperatorChoice>> {
    let [left, right] = types else {
        return None;
    };
    let ty = [left, right]
        .into_iter()
        .flatten()
        .find(|ty| matches!(ty.oid, MACADDR | MACADDR8))?;
    let row = OPERATORS
        .iter()
        .find(|row| row.name == op && row.left == ty.oid && row.right == ty.oid)?;
    if [left, right]
        .into_iter()
        .flatten()
        .any(|other| other.oid != ty.oid)
    {
        let names: Vec<String> = [left, right]
            .into_iter()
            .map(|operand| match operand {
                Some(operand) => format_type(operand.oid, None),
                None => "unknown".to_string(),
            })
            .collect();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        return Some(Err(undefined_operator_of(op, &names)));
    }
    Some(Ok(OperatorChoice::Chosen(ChosenOperator {
        id: row.oid,
        operands: vec![ty.cast_to.clone(), ty.cast_to.clone()],
        cast_operands: vec![],
        function: None,
    })))
}

/// The choice of the operator `op` when an operand is of type inet or cidr.
/// PostgreSQL has the rows of these operators for inet only, and a cidr takes
/// them through its implicit cast to inet, so an operand of either type is read
/// as an inet, as is a string literal or parameter, which is cast to the type
/// of its slot. The integer of `inet + 5` is read as a bigint. An operand of another type finds no operator.
///
/// FIXME(pg-catalog): This hand-codes the `oprcode` of the rows of inet, which names the function that runs the row. The function a row names, once pg_proc has the functions of every row, replaces `NETWORK_OPERATOR_FUNCTIONS`.
fn network_operator_choice(op: &str, types: &[Option<Checked>]) -> Result<OperatorChoice> {
    let as_inet = |ty: &Option<Checked>| match ty {
        Some(ty) if ty.oid == CIDR => Some(INET),
        Some(ty) => Some(ty.oid),
        None => None,
    };
    let oids: Vec<Option<i64>> = types.iter().map(as_inet).collect();
    // An operand where the row has an inet is an inet or a cidr, or has no
    // type yet. Another type has no implicit cast to inet, and only an
    // integer has one to bigint.
    let takes = |operand: Option<i64>, expected: i64| match expected {
        INET => operand.is_none_or(|operand| operand == INET),
        INT8 => operand.is_none_or(|operand| matches!(operand, INT2 | INT4 | INT8)),
        _ => fits(operand, expected, text_is_a_guess(types)),
    };
    let takes_operands = |row: &&Operator| match oids[..] {
        [right] => row.left == NONE && takes(right, row.right),
        [left, right] => row.left != NONE && takes(left, row.left) && takes(right, row.right),
        _ => false,
    };
    let Some(row) = OPERATORS
        .iter()
        .filter(|row| row.name == op && (row.left == INET || row.right == INET))
        .find(takes_operands)
    else {
        let names: Vec<String> = types
            .iter()
            .map(|operand| match operand {
                Some(operand) => format_type(operand.oid, None),
                None => "unknown".to_string(),
            })
            .collect();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        return Err(undefined_operator_of(op, &names));
    };
    let named = |name: &str| ast::Type {
        namespace: None,
        name: name.to_string(),
        size: None,
        array_dimensions: 0,
    };
    let operand = |oid: i64| match oid {
        INET => named("inet"),
        INT8 => named("bigint"),
        other => unreachable!("the rows of inet take inet and bigint, not {other}"),
    };
    let operands: Vec<ast::Type> = [row.left, row.right]
        .into_iter()
        .filter(|oid| *oid != NONE)
        .map(operand)
        .collect();
    let function = NETWORK_OPERATOR_FUNCTIONS
        .iter()
        .find(|(oid, _, _)| *oid == row.oid)
        .map(|(_, name, result)| OperatorFunction {
            name: name.to_string(),
            result: named(result),
        });
    Ok(OperatorChoice::Chosen(ChosenOperator {
        id: row.oid,
        operands,
        cast_operands: types.iter().map(Option::is_none).collect(),
        function,
    }))
}

/// The function that runs each row of inet that is not a comparison, with the
/// type of its result.
const NETWORK_OPERATOR_FUNCTIONS: [(i64, &str, &str); 12] = [
    (931, "network_sub", "boolean"),
    (932, "network_subeq", "boolean"),
    (933, "network_sup", "boolean"),
    (934, "network_supeq", "boolean"),
    (2634, "inetnot", "inet"),
    (2635, "inetand", "inet"),
    (2636, "inetor", "inet"),
    (2637, "inetpl", "inet"),
    (2638, "int8pl_inet", "inet"),
    (2639, "inetmi_int8", "inet"),
    (2640, "inetmi", "bigint"),
    (3552, "network_overlap", "boolean"),
];

/// The choice of the row `row` of bytea: both operands are read as bytea.
fn bytea_row_choice(row: &Operator) -> OperatorChoice {
    let bytea = ast::Type {
        namespace: None,
        name: "bytea".to_string(),
        size: None,
        array_dimensions: 0,
    };
    let boolean = ast::Type {
        namespace: None,
        name: "boolean".to_string(),
        size: None,
        array_dimensions: 0,
    };
    // FIXME(pg-catalog): This hand-codes the oprcode of the rows of bytea that need a function of the frontend. The comparisons run in the engine, which compares blobs as `byteaeq` and its kin do. The function a row names, once pg_proc has the functions of every row, replaces this.
    let function = match row.name {
        "||" => Some(("byteacat", &bytea)),
        "~~" => Some(("bytealike", &boolean)),
        _ => None,
    }
    .map(|(name, result)| OperatorFunction {
        name: name.to_string(),
        result: result.clone(),
    });
    OperatorChoice::Chosen(ChosenOperator {
        id: row.oid,
        operands: vec![bytea.clone(), bytea],
        cast_operands: vec![],
        function,
    })
}

/// Whether casting the operand to the type `wanted` changes its stored form: a
/// date becomes the timestamp at its midnight, and a time becomes the interval
/// since midnight.
fn converts_stored_form(operand: Option<&Checked>, wanted: i64) -> bool {
    operand.is_some_and(|operand| {
        operand.engine.is_none()
            && matches!(
                (operand.oid, wanted),
                (DATE, TIMESTAMP | TIMESTAMPTZ) | (TIME, INTERVAL)
            )
    })
}

/// The choice of a prefix operator for an operand that no row takes as it is
/// but that casts implicitly to the operand of one, such as `-time`, which is
/// `-interval`.
fn prefix_implicit_cast_choice(op: &str, operand: &Checked) -> Option<OperatorChoice> {
    let has_exact_row = OPERATORS
        .iter()
        .any(|row| row.name == op && row.left == NONE && row.right == operand.oid);
    if has_exact_row {
        return None;
    }
    let rows: Vec<&Operator> = OPERATORS
        .iter()
        .filter(|row| row.name == op && row.left == NONE)
        .filter(|row| implicitly_casts(operand.oid, row.right))
        .collect();
    let [row] = rows[..] else {
        return None;
    };
    Some(OperatorChoice::Chosen(ChosenOperator {
        id: row.oid,
        operands: vec![row_type(row.right)],
        cast_operands: vec![converts_stored_form(Some(operand), row.right)],
        function: row_function(row),
    }))
}

/// The type of `oid` as a type of the operands of a choice.
fn row_type(oid: i64) -> ast::Type {
    ast::Type {
        namespace: None,
        name: pg_type_name(oid)
            .expect("a row names types of pg_type")
            .to_string(),
        size: None,
        array_dimensions: 0,
    }
}

/// FIXME(registered-types): The engine casts an operand that is not a string literal only when the choice says so (`cast_operands`), and this says so for a cast that wraps a negative integer, which is the cast of an integer to oid, for the cast of a number to a float in the arithmetic of a registered float, and for a cast that writes the operand as text (see `writes_as_text`). The cast of any other operand to the type of the row is left to the engine, which compares the stored values. Once the operand casts come from the operator that `id` names, the choice of any operator says so.
/// PostgreSQL's choice of an operator for operands that no row takes as they
/// are (`oper_select_candidate` in parse_oper.c). An operand of unknown type,
/// such as a string literal, is taken to have the type of the other when a row
/// takes two operands of that type. Otherwise the candidates are the rows named
/// `op` that every operand converts to with an implicit cast, an operand of
/// unknown type converting to any type, and a pseudo-type taking every type that
/// is not an array. Of the candidates, the ones that most operands have the
/// type of, then the ones that most operands have the type of or the preferred
/// type of the category of that operand, which is float8 for numbers and text
/// for strings, and then, for an operand of unknown type, the ones that take a
/// string there. More than one row left fails with 42725. A choice is only
/// given when a cast changes an operand, and the operands that it casts are
/// those.
fn implicit_cast_choice(op: &str, types: &[Option<Checked>]) -> Result<Option<OperatorChoice>> {
    if let [Some(operand)] = types {
        return Ok(prefix_implicit_cast_choice(op, operand));
    }
    let [left, right] = types else {
        return Ok(None);
    };
    let given = [left, right].map(|ty| ty.as_ref().map(|ty| ty.oid));
    if given == [None, None] {
        return Ok(None);
    }
    let assumed = [given[0].or(given[1]), given[1].or(given[0])];
    let exact_row = OPERATORS.iter().find(|row| {
        row.name == op && Some(row.left) == assumed[0] && Some(row.right) == assumed[1]
    });
    let row = match exact_row {
        Some(row) => row,
        None => match select_candidate(op, given, guesses(types))? {
            Some(row) => row,
            None => return Ok(None),
        },
    };
    let float_arithmetic = is_float_arithmetic(op, types);
    let casts = |operand: Option<&Checked>, wanted: i64| {
        casts_wrapping(operand, wanted)
            || (float_arithmetic && casts_to_float(operand, wanted))
            || writes_as_text(operand, wanted)
    };
    let unknown_array = |operand: &Option<Checked>, other: &Option<Checked>, wanted: i64| {
        let known = other
            .as_ref()
            .filter(|ty| pg_type_category(ty.oid) == Some('A'))?;
        (operand.is_none() && matches!(wanted, ANYARRAY | ANYCOMPATIBLEARRAY))
            .then(|| known.cast_to.clone())
    };
    let array_of_the_other = [
        unknown_array(left, right, row.left),
        unknown_array(right, left, row.right),
    ];
    let function = row_function(row);
    // An operand of unknown type is read as the type of its place in the row,
    // which a function of the frontend needs: it takes the stored form.
    let reads_unknown = |operand: &Option<Checked>| function.is_some() && operand.is_none();
    let cast_operands = vec![
        casts(left.as_ref(), row.left)
            || array_of_the_other[0].is_some()
            || converts_stored_form(left.as_ref(), row.left)
            || reads_unknown(left),
        casts(right.as_ref(), row.right)
            || array_of_the_other[1].is_some()
            || converts_stored_form(right.as_ref(), row.right)
            || reads_unknown(right),
    ];
    if !cast_operands.contains(&true) && function.is_none() {
        return Ok(None);
    }
    let wanted = |oid: i64, array: Option<ast::Type>| {
        array.unwrap_or_else(|| ast::Type {
            namespace: None,
            name: if oid == ANYNONARRAY {
                "text"
            } else {
                pg_type_name(oid).expect("a row names types of pg_type")
            }
            .to_string(),
            size: None,
            array_dimensions: 0,
        })
    };
    let [left_array, right_array] = array_of_the_other;
    Ok(Some(OperatorChoice::Chosen(ChosenOperator {
        id: row.oid,
        operands: vec![wanted(row.left, left_array), wanted(row.right, right_array)],
        cast_operands,
        function,
    })))
}

/// The rows named `op` that the operands convert to with implicit casts, narrowed
/// as `oper_select_candidate` does, and the one row that is left.
fn select_candidate(
    op: &str,
    given: [Option<i64>; 2],
    guesses: Guesses,
) -> Result<Option<&'static Operator>> {
    let slot_type = |row: &Operator, slot: usize| if slot == 0 { row.left } else { row.right };
    let takes = |row: &Operator, slot: usize| {
        given[slot].is_none_or(|oid| implicitly_casts(oid, slot_type(row, slot)))
    };
    let exact_matches = |row: &Operator| {
        (0..2)
            .filter(|&slot| given[slot] == Some(slot_type(row, slot)))
            .count()
    };
    let preferred_matches = |row: &Operator| {
        (0..2)
            .filter(|&slot| {
                given[slot].is_some_and(|oid| {
                    oid == slot_type(row, slot)
                        || (pg_type_category(oid) == pg_type_category(slot_type(row, slot))
                            && is_preferred_type(slot_type(row, slot)))
                })
            })
            .count()
    };
    let mut candidates: Vec<&'static Operator> = OPERATORS
        .iter()
        .filter(|row| {
            row.name == op
                && row.left != NONE
                && takes(row, 0)
                && takes(row, 1)
                && polymorphic_types_agree(row, given, guesses)
        })
        .collect();
    let Some(most) = candidates.iter().map(|row| exact_matches(row)).max() else {
        return Ok(None);
    };
    candidates.retain(|row| exact_matches(row) == most);
    let Some(most_preferred) = candidates.iter().map(|row| preferred_matches(row)).max() else {
        return Ok(None);
    };
    candidates.retain(|row| preferred_matches(row) == most_preferred);
    if candidates.len() > 1 && given.contains(&None) {
        keep_the_category_of_unknown_operands(&mut candidates, given, slot_type);
    }
    if candidates.len() > 1 && given.contains(&None) {
        let known: Vec<i64> = given.iter().flatten().copied().collect();
        if known.windows(2).all(|pair| pair[0] == pair[1]) {
            let same_as_known = |row: &Operator| {
                let known_type = known.first().copied();
                (0..2).filter(|&slot| given[slot].is_none()).all(|slot| {
                    let ty = slot_type(row, slot);
                    known_type.is_some_and(|known| ty == known || implicitly_casts(known, ty))
                        || (is_polymorphic(ty) && polymorphic_takes(ty, known_type))
                }) && polymorphic_types_agree(row, [known_type; 2], guesses)
            };
            if candidates.iter().filter(|row| same_as_known(row)).count() == 1 {
                candidates.retain(|row| same_as_known(row));
            }
        }
    }
    match candidates[..] {
        [row] => Ok(Some(row)),
        _ => Err(operator_is_not_unique(op, given)),
    }
}

/// The step of `func_select_candidate` that looks at the type category of each
/// operand of unknown type: it takes the category of the candidates, the string
/// category when the candidates differ and one of them is a string, and keeps
/// the candidates of that category, and the ones that take the preferred type of
/// it when one does. Nothing is kept out when the categories conflict.
fn keep_the_category_of_unknown_operands(
    candidates: &mut Vec<&'static Operator>,
    given: [Option<i64>; 2],
    slot_type: impl Fn(&Operator, usize) -> i64,
) {
    let mut wanted: Vec<(usize, Option<char>, bool)> = Vec::new();
    for slot in (0..2).filter(|&slot| given[slot].is_none()) {
        let mut category = None;
        let mut has_preferred = false;
        let mut conflict = false;
        for row in candidates.iter() {
            let ty = slot_type(row, slot);
            let (current, preferred) = (pg_type_category(ty), is_preferred_type(ty));
            if category.is_none() {
                category = Some(current);
                has_preferred = preferred;
            } else if category == Some(current) {
                has_preferred |= preferred;
            } else if current == Some('S') {
                category = Some(current);
                has_preferred = preferred;
            } else {
                conflict = true;
            }
        }
        if conflict && category != Some(Some('S')) {
            return;
        }
        wanted.push((slot, category.flatten(), has_preferred));
    }
    candidates.retain(|row| {
        wanted.iter().all(|&(slot, category, has_preferred)| {
            let ty = slot_type(row, slot);
            pg_type_category(ty) == category && (!has_preferred || is_preferred_type(ty))
        })
    });
}

fn operator_is_not_unique(op: &str, given: [Option<i64>; 2]) -> LimboError {
    let name = |oid: Option<i64>| oid.map_or("unknown".to_string(), |oid| format_type(oid, None));
    sqlstate_error_with_hint(
        ERRCODE_AMBIGUOUS_FUNCTION,
        format!(
            "operator is not unique: {} {op} {}",
            name(given[0]),
            name(given[1])
        ),
        "Could not choose a best candidate operator. You might need to add explicit type casts.",
    )
}

/// Whether casting the operand to the type `wanted` of a row writes it as
/// text: the implicit cast of its type to text converts it (see
/// `converts_to_text`), and the functions of `anynonarray || text` and
/// `text || anynonarray` write the operand with the output function of its
/// type.
fn writes_as_text(operand: Option<&Checked>, wanted: i64) -> bool {
    operand.is_some_and(|operand| {
        (wanted == TEXT && converts_to_text(operand.oid)) || wanted == ANYNONARRAY
    })
}

/// Whether `op` is an arithmetic operator and an operand is of a registered
/// float type: the operator then runs a function of the frontend, which takes
/// operands of the types of its row.
fn is_float_arithmetic(op: &str, types: &[Option<Checked>]) -> bool {
    ["+", "-", "*", "/"].contains(&op)
        && types
            .iter()
            .flatten()
            .any(|ty| ty.engine.is_none() && float_type(ty.oid).is_some())
}

/// Whether casting the operand to the float type `wanted` gives it the type
/// that the function of the row takes: an integer or a number that has no
/// registered type is a float of the engine, and becomes a float4 or a
/// float8.
fn casts_to_float(operand: Option<&Checked>, wanted: i64) -> bool {
    float_type(wanted).is_some()
        && operand.is_some_and(|operand| {
            operand.engine.is_some()
                || integer_type(operand.oid).is_some()
                || operand.oid == NUMERIC
        })
}

/// FIXME(registered-types): Two integers that have no registered type, such as two integers written in the statement or count(*), are left to the engine, because one engine type stands for integer and bigint (see `engine_type_oid`). So `2147483647 + 1` gives 2147483648, where PostgreSQL fails with 22003. A type for an integer literal by its value, and for a function result from prorettype of its pg_proc row, replace this.
/// The choice of the operator that runs `op` on operands that are all
/// integers, one of them at least of a registered integer type, or that are
/// all of registered float types.
fn operator_function_choice(op: &str, types: &[Option<Checked>]) -> OperatorChoice {
    let Some(types) = types.iter().map(Option::as_ref).collect::<Option<Vec<_>>>() else {
        return OperatorChoice::LeftToTheEngine;
    };
    let Some(function) = operator_function(op, &types) else {
        return OperatorChoice::LeftToTheEngine;
    };
    let oids: Vec<i64> = types.iter().map(|ty| ty.oid).collect();
    let takes_these = |row: &&Operator| match oids[..] {
        [right] => row.name == op && row.left == NONE && row.right == right,
        [left, right] => row.name == op && row.left == left && row.right == right,
        _ => false,
    };
    let row = OPERATORS
        .iter()
        .find(takes_these)
        .expect("an operator function is the oprcode of a row");
    OperatorChoice::Chosen(ChosenOperator {
        id: row.oid,
        operands: types.iter().map(|ty| ty.cast_to.clone()).collect(),
        cast_operands: vec![],
        function: Some(function),
    })
}

/// The function that runs `op` on operands of exactly these types.
fn operator_function(op: &str, types: &[&Checked]) -> Option<OperatorFunction> {
    integer_operator_function(op, types)
        .or_else(|| float_operator_function(op, types))
        .or_else(|| {
            let oids: Vec<i64> = types.iter().map(|ty| ty.oid).collect();
            let row = OPERATORS.iter().find(|row| {
                row.name == op
                    && match oids[..] {
                        [right] => row.left == NONE && row.right == right,
                        [left, right] => row.left == left && row.right == right,
                        _ => false,
                    }
            })?;
            row_function(row)
        })
}

/// The function of the row `row` when a function of the frontend runs it: the
/// function that `oprcode` of the row names in PostgreSQL, if the frontend has
/// one with that name, and the type `oprresult` of the row.
fn row_function(row: &Operator) -> Option<OperatorFunction> {
    let operator = turso_pg_catalog::PgOperator::by_oid(u32::try_from(row.oid).ok()?)?;
    let name = turso_pg_catalog::PgProc::by_oid(operator.oprcode)?.proname;
    if !DateOperator::is_function(name) && !IntervalOperator::is_operator_function(name) {
        return None;
    }
    Some(OperatorFunction {
        name: name.to_string(),
        result: row_type(row.result),
    })
}

/// FIXME(registered-types): A float that has no registered type, such as a decimal written in the statement or the result of a function, is left to the engine, because the engine type REAL stands for double precision and numeric. A type for each value replaces this.
fn float_operator_function(op: &str, types: &[&Checked]) -> Option<OperatorFunction> {
    if types.iter().any(|ty| ty.engine.is_some()) {
        return None;
    }
    typed_operator_function(types, float_type, |left, right| {
        let operator = FloatOperator::find(op, left, right)?;
        Some((
            operator.function_name(),
            operator.result().name().to_string(),
        ))
    })
}

fn integer_operator_function(op: &str, types: &[&Checked]) -> Option<OperatorFunction> {
    if types.iter().all(|ty| ty.engine.is_some()) {
        return None;
    }
    typed_operator_function(types, integer_type, |left, right| {
        let operator = IntegerOperator::find(op, left, right)?;
        Some((
            operator.function_name(),
            operator.result().name().to_string(),
        ))
    })
}

/// The function of the row whose operands are the types that
/// `type_of` finds for `types`. `find` gives the name of the function and the
/// name of its result type for the left operand (none for a prefix operator)
/// and the right operand.
fn typed_operator_function<T>(
    types: &[&Checked],
    type_of: fn(i64) -> Option<T>,
    find: impl Fn(Option<T>, T) -> Option<(String, String)>,
) -> Option<OperatorFunction>
where
    T: Copy,
{
    let operand_types = types
        .iter()
        .map(|ty| type_of(ty.oid))
        .collect::<Option<Vec<_>>>()?;
    let (name, result) = match operand_types[..] {
        [right] => find(None, right),
        [left, right] => find(Some(left), right),
        _ => None,
    }?;
    Some(OperatorFunction {
        name,
        result: ast::Type {
            namespace: None,
            name: result,
            size: None,
            array_dimensions: 0,
        },
    })
}

fn float_type(oid: i64) -> Option<FloatType> {
    match oid {
        FLOAT4 => Some(FloatType::Float4),
        FLOAT8 => Some(FloatType::Float8),
        _ => None,
    }
}

pub(crate) fn integer_type(oid: i64) -> Option<IntegerType> {
    match oid {
        INT2 => Some(IntegerType::Int2),
        INT4 => Some(IntegerType::Int4),
        INT8 => Some(IntegerType::Int8),
        _ => None,
    }
}

/// PostgreSQL's choice of the `=` (`<>` for NOT IN) of `x IN (a, b, ...)` for
/// the values that read no column (`transformAExprIn` in parse_expr.c). The
/// operands are `x` and then each of those values:
///
/// 1. An operand has a type that `CHECKED_TYPES` does not name, or has no
///    type at all: the engine runs its own comparisons.
/// 2. There is one such value, or the operands have no common type
///    (`select_common_type`): each value is compared with `x` alone, which
///    `choose_operator` decides.
/// 3. The common type is a number type, or has an INPUT, and a row takes two
///    operands of that type: each string literal is read as that type.
/// 4. Otherwise the engine runs its own comparisons.
///
/// Every type of `CHECKED_TYPES` but json, regclass, regtype and text[] has a
/// row for `=` and `<>` with itself, and regclass and regtype take the rows of
/// oid, so a common type other than json never makes the operator undefined.
/// A list of json values has no operator, as in PostgreSQL. text[] is listed
/// only for the row of `jsonb - text[]`, and the rows do not check an array
/// operand. A string literal in a list with a regclass is read as a regclass,
/// as PostgreSQL does, where `=` reads it as an oid.
pub(crate) fn choose_list_operator(
    op: &str,
    operands: &[OperandType],
) -> Result<Option<OperatorChoice>> {
    if let [value, items @ ..] = operands {
        for item in items {
            check_enum_operands(op, &[value.clone(), item.clone()])?;
        }
    }
    let Some(types) = checked_operand_types(operands) else {
        return Ok(Some(OperatorChoice::LeftToTheEngine));
    };
    let oids: Vec<Option<i64>> = types
        .iter()
        .map(|ty| ty.as_ref().map(|ty| ty.oid))
        .collect();
    let values = &oids[1..];
    let Some(common) = common_type(&oids).filter(|_| values.len() > 1) else {
        return Ok(None);
    };
    // A cidr takes the rows of inet, and a string literal in the list is read as an inet.
    let common = if common == CIDR { INET } else { common };
    let row_type = if is_oid_alias(common) { OID } else { common };
    let takes_two =
        |row: &&Operator| row.name == op && row.left == row_type && row.right == row_type;
    let row = OPERATORS.iter().find(takes_two);
    if row.is_none() {
        // A list of json values has no operator, as in PostgreSQL.
        check_operator(op, &[Some(common), Some(common)], guesses(&types))?;
    }
    let Some(ty) = types
        .iter()
        .flatten()
        .find(|ty| ty.oid == common || (common == INET && ty.oid == CIDR))
    else {
        return Ok(Some(OperatorChoice::LeftToTheEngine));
    };
    let as_inet;
    let ty = if ty.oid == CIDR {
        as_inet = Checked {
            oid: INET,
            cast_to: ast::Type {
                namespace: None,
                name: "inet".to_string(),
                size: None,
                array_dimensions: 0,
            },
            engine: None,
        };
        &as_inet
    } else {
        ty
    };
    let is_number = pg_type_category(common) == Some('N');
    let Some(row) = row.filter(|_| is_number || type_input(common).is_some()) else {
        return Ok(Some(OperatorChoice::LeftToTheEngine));
    };
    let literals: Vec<&String> = operands
        .iter()
        .filter_map(|operand| match operand {
            OperandType::StringLiteral(literal) => Some(literal),
            _ => None,
        })
        .collect();
    // The numbers of the list that have no registered type are cast to the
    // common type when it is a float, so `a IN (0.1, 0.2)` for a float4 `a`
    // compares float4 values, as PostgreSQL does.
    let casts_to_float: Vec<bool> = types
        .iter()
        .map(|operand| casts_to_float(operand.as_ref(), common))
        .collect();
    // A parameter holds the text it was sent as, and is cast to the common
    // type, as a string literal is read as it.
    let has_parameter = operands
        .iter()
        .any(|operand| matches!(operand, OperandType::Untyped));
    let mut left_to_the_engine =
        literals.is_empty() && !casts_to_float.contains(&true) && !has_parameter;
    for literal in literals.iter().filter(|_| is_number) {
        if is_oid_alias(common) {
            continue;
        }
        if is_spelling_left_to_the_engine(literal, ty) {
            left_to_the_engine = true;
        } else {
            check_number_literal(literal, ty)?;
        }
    }
    if left_to_the_engine {
        return Ok(Some(OperatorChoice::LeftToTheEngine));
    }
    Ok(Some(OperatorChoice::Chosen(ChosenOperator {
        id: row.oid,
        operands: vec![ty.cast_to.clone(); operands.len()],
        cast_operands: types
            .iter()
            .zip(&casts_to_float)
            .zip(operands)
            .map(|((operand, to_float), written)| {
                *to_float
                    || casts_wrapping(operand.as_ref(), common)
                    || matches!(written, OperandType::Untyped)
            })
            .collect(),
        function: None,
    })))
}

/// The type that `select_common_type` (parse_coerce.c) gives these operands, a
/// string literal or parameter being `None`: the first type, replaced by a
/// later one of its category when the first casts to the later implicitly and
/// not the other way, unless the first is the preferred type of the category.
/// It is `None` when two types are of different categories or a type does not
/// cast implicitly to the one chosen, and text when no operand has a type.
fn common_type(types: &[Option<i64>]) -> Option<i64> {
    let chosen = select_common_type(types).ok()?;
    let all_cast = types
        .iter()
        .flatten()
        .all(|&ty| ty == chosen || casts_implicitly(ty, chosen));
    all_cast.then_some(chosen)
}

/// PostgreSQL's `select_common_type` (parse_coerce.c): the one type of several
/// inputs of a CASE, a UNION, a COALESCE, a GREATEST, an ARRAY or the values of an IN list. An
/// input of unknown type, which is `None`, takes no part, and when every input
/// is unknown the type is text. The first input of a type is the candidate. An input of
/// another type is refused when it is in another category of `pg_type`, so the
/// error holds the two types. When it is in the same category it becomes the
/// candidate if the candidate is not the preferred type of the category, the
/// candidate casts implicitly to it in `pg_cast`, and it does not cast back.
// FIXME(pg-catalog): turso_pg_typing::common_type applies the same rule to
// typed expressions, from the pg_cast rows. Move this rule, its inputs of
// unknown type and its pair of types for the error, and select_candidate,
// into that crate, so that one copy reads the catalog.
fn select_common_type(types: &[Option<i64>]) -> std::result::Result<i64, [i64; 2]> {
    let mut candidate: Option<i64> = None;
    for &ty in types.iter().flatten() {
        let Some(current) = candidate else {
            candidate = Some(ty);
            continue;
        };
        if ty == current {
            continue;
        }
        if pg_type_category(ty) != pg_type_category(current) {
            return Err([current, ty]);
        }
        if !is_preferred_type(current)
            && implicitly_casts(current, ty)
            && !implicitly_casts(ty, current)
        {
            candidate = Some(ty);
        }
    }
    Ok(candidate.unwrap_or(TEXT))
}

/// Whether an operand has a type of the string category of `pg_type`: text,
/// varchar, bpchar and name.
pub(crate) fn is_string_operand(operand: &OperandType) -> bool {
    operand_oid(operand)
        .is_some_and(|(oid, dimensions)| dimensions == 0 && pg_type_category(oid) == Some('S'))
}

/// The type that the inputs of `construct`, a CASE, UNION, COALESCE or other
/// construct that PostgreSQL names in the error, have in common, as the name of a
/// type, when the inputs are cast to it. `None` when they have the type
/// already, and when the engine decides.
///
/// FIXME(registered-types): The number types are decided by `common_float_type`, and any
/// other common type is found only when an input is of a registered type. The engine
/// types an integer or a decimal that has no registered type as one of its own types, which stands for
/// several of PostgreSQL's, so the common type of such inputs is left to the engine. A
/// type for each value replaces this.
pub(crate) fn common_type_name(
    construct: &str,
    operands: &[OperandType],
) -> Result<Option<&'static str>> {
    if let Some(float) = common_float_type(operands) {
        return Ok(Some(float));
    }
    refuse_enum_next_to_another_type(construct, operands)?;
    let Some(types) = checked_operand_types(operands) else {
        return Ok(None);
    };
    let has_parameter = operands
        .iter()
        .any(|operand| matches!(operand, OperandType::Untyped));
    if !types.iter().flatten().any(|ty| ty.engine.is_none()) {
        return Ok(has_parameter
            .then(|| number_type_of_engine_inputs(&types))
            .flatten());
    }
    let oids: Vec<Option<i64>> = types
        .iter()
        .map(|ty| ty.as_ref().map(|ty| ty.oid))
        .collect();
    let chosen = match select_common_type(&oids) {
        Ok(chosen) => chosen,
        Err([first, second]) if types.iter().flatten().all(|ty| ty.engine.is_none()) => {
            return Err(sqlstate_error(
                ERRCODE_DATATYPE_MISMATCH,
                format!(
                    "{construct} types {} and {} cannot be matched",
                    format_type(first, None),
                    format_type(second, None)
                ),
                None,
            ));
        }
        Err(_) => return Ok(None),
    };
    // A parameter holds the text it was sent as, so it needs the type as a
    // string literal does.
    let has_literal = has_parameter
        || operands
            .iter()
            .any(|operand| matches!(operand, OperandType::StringLiteral(_)));
    let literal_needs_type = has_literal && pg_type_category(chosen) != Some('S');
    if types.iter().flatten().all(|ty| ty.oid == chosen) && !literal_needs_type {
        return Ok(None);
    }
    let all_registered = types.iter().flatten().all(|ty| ty.engine.is_none());
    if let Some(unconvertible) = types
        .iter()
        .flatten()
        .find(|ty| all_registered && !implicitly_casts(ty.oid, chosen))
    {
        return Err(sqlstate_error(
            ERRCODE_CANNOT_COERCE,
            format!(
                "{construct} could not convert type {} to {}",
                format_type(unconvertible.oid, None),
                format_type(chosen, None)
            ),
            None,
        ));
    }
    Ok(pg_type_name(chosen))
}

/// FIXME(registered-types): The engine type of a number stands for several PostgreSQL types, so this takes the widest of its kind. A type for each value replaces this.
/// The number type that a parameter next to numbers of the engine's own types
/// is cast to: every typed input is an integer, or every one is a real.
fn number_type_of_engine_inputs(types: &[Option<Checked>]) -> Option<&'static str> {
    let mut engine_types = types.iter().flatten().map(|ty| ty.engine);
    let first = engine_types.next()??;
    if !engine_types.all(|ty| ty == Some(first)) {
        return None;
    }
    let is_scalar = types
        .iter()
        .flatten()
        .all(|ty| ty.cast_to.array_dimensions == 0);
    match first {
        EngineType::Integer if is_scalar => Some("int8"),
        EngineType::Real if is_scalar => Some("float8"),
        _ => None,
    }
}

/// Fails as `select_common_type` does when an input is an enum and another
/// input, that is not a literal or a parameter, is not the same enum: an enum
/// has no type in common with another type.
fn refuse_enum_next_to_another_type(construct: &str, operands: &[OperandType]) -> Result<()> {
    let Some(first) = operands.iter().find(|operand| {
        !matches!(
            operand,
            OperandType::StringLiteral(_) | OperandType::Untyped
        )
    }) else {
        return Ok(());
    };
    let is_enum = |operand: &OperandType| matches!(operand, OperandType::Enum(_));
    if !operands.iter().any(is_enum) {
        return Ok(());
    }
    let same_enum = |other: &OperandType| match (first, other) {
        (OperandType::Enum(a), OperandType::Enum(b)) => {
            a.array_dimensions == 0 && a.name.eq_ignore_ascii_case(&b.name)
        }
        _ => false,
    };
    let mismatch = operands.iter().find(|other| {
        !matches!(
            other,
            OperandType::StringLiteral(_)
                | OperandType::Untyped
                | OperandType::Unnamed
                | OperandType::Null
        ) && !same_enum(other)
    });
    match mismatch {
        Some(other) => Err(sqlstate_error(
            ERRCODE_DATATYPE_MISMATCH,
            format!(
                "{construct} types {} and {} cannot be matched",
                operand_type_name(first),
                operand_type_name(other)
            ),
            None,
        )),
        None => Ok(()),
    }
}

/// FIXME(pg-catalog): This finds the common type only when it is a float4 or a float8 and an operand is of a registered float type. The common type of any other operands is left to the engine. The implicit casts of pg_cast and the categories of pg_type decide it for every type.
/// The common type of operands that include a registered float, when it is a
/// float4 or a float8, as `select_common_type` finds it: a float4 with
/// integers and decimals is a float4, and any float8 makes a float8. A REAL of
/// the engine is taken to be a float8, and a decimal to be a numeric.
fn common_float_type(operands: &[OperandType]) -> Option<&'static str> {
    let types = checked_operand_types(operands)?;
    if !types
        .iter()
        .flatten()
        .any(|ty| ty.engine.is_none() && float_type(ty.oid).is_some())
    {
        return None;
    }
    let oids: Vec<Option<i64>> = types
        .iter()
        .map(|ty| ty.as_ref().map(|ty| ty.oid))
        .collect();
    match common_type(&oids)? {
        FLOAT4 => Some("float4"),
        FLOAT8 => Some("float8"),
        _ => None,
    }
}

fn casts_implicitly(from: i64, to: i64) -> bool {
    IMPLICIT_CASTS.contains(&(from, to))
}

/// FIXME(pg-catalog): This hand-codes the rows of pg_cast with castcontext 'i' between the types of `CHECKED_TYPES`. A lookup in pg_cast replaces it, and `fits`, which takes the implicit casts to be every cast within a typcategory, uses the same lookup.
const IMPLICIT_CASTS: [(i64, i64); 19] = [
    (TIME, INTERVAL),
    (DATE, TIMESTAMP),
    (DATE, TIMESTAMPTZ),
    (TIMESTAMP, TIMESTAMPTZ),
    (FLOAT4, FLOAT8),
    (INT2, INT4),
    (INT2, INT8),
    (INT2, FLOAT4),
    (INT2, FLOAT8),
    (INT2, NUMERIC),
    (INT4, INT8),
    (INT4, FLOAT4),
    (INT4, FLOAT8),
    (INT4, NUMERIC),
    (INT8, FLOAT4),
    (INT8, FLOAT8),
    (INT8, NUMERIC),
    (NUMERIC, FLOAT4),
    (NUMERIC, FLOAT8),
];

/// The operand types whose operators are decided by core's operator signatures
/// for the arithmetic and bit operators, and the prefix `-` and `~`. Core has
/// no signature for a comparison, so `OPERATORS` decides every comparison.
///
/// FIXME(pg-catalog): Core runs these operators with its own functions (`numeric_add`) and decides which operand types they take. Once `pg_operator` names the function of each row (`oprcode`, with `pg_proc` under PostgreSQL's oids) and `pg_cast` gives the implicit casts, the rows decide these operators too and this list goes away.
const OPERATORS_RUN_BY_CORE: [i64; 1] = [NUMERIC];

/// Whether core's operator signatures, and not `OPERATORS`, decide whether
/// `op` exists for these operands: an operand is a registered type of
/// `OPERATORS_RUN_BY_CORE`. A decimal written in the statement is not
/// registered, so it does not count.
fn is_run_by_core(op: &str, types: &[Option<Checked>]) -> bool {
    !COMPARISONS.contains(&op)
        && types
            .iter()
            .flatten()
            .any(|ty| ty.engine.is_none() && OPERATORS_RUN_BY_CORE.contains(&ty.oid))
}

/// FIXME(registered-types): The engine types a value that has no registered type, such as a decimal literal or the result of a function, REAL, which cannot hold NaN or an exponent past a double, so these spellings are compared as text and give false. Once every value has a registered type, the input function of the type reads every spelling and this function goes away.
/// Whether `literal` is a value of the type `oid` that PostgreSQL reads but
/// the engine cannot store or the input check here does not know. The integer
/// types and oid, and a registered float4, float8 or numeric, read every
/// spelling themselves. For a value of the engine it is a number in the hex, octal or binary
/// spelling or with underscores between digits, NaN and the infinities, and a
/// number with an exponent past the range of a double, which a numeric holds.
/// The engine names a numeric REAL, so that exponent is not refused. The
/// operator is left to the engine for these, as for any literal.
fn is_spelling_left_to_the_engine(literal: &str, ty: &Checked) -> bool {
    let oid = ty.oid;
    let reads_every_spelling = ty.engine.is_none() && [FLOAT4, FLOAT8, NUMERIC].contains(&oid);
    if [INT2, INT4, INT8, OID].contains(&oid) || reads_every_spelling {
        return false;
    }
    let text = literal.trim();
    let digits = text.trim_start_matches(['+', '-']);
    let lower = digits.to_ascii_lowercase();
    let has_prefix = ["0x", "0o", "0b"]
        .iter()
        .any(|prefix| lower.starts_with(prefix));
    if has_prefix || digits.contains('_') {
        return true;
    }
    if ![FLOAT4, FLOAT8, NUMERIC].contains(&oid) {
        return false;
    }
    if ["nan", "inf", "infinity"]
        .iter()
        .any(|special| digits.eq_ignore_ascii_case(special))
    {
        return true;
    }
    [FLOAT8, NUMERIC].contains(&oid) && text.parse::<f64>().is_ok_and(f64::is_infinite)
}

/// FIXME(registered-types): TEMPORARY. This check goes away once numeric and double precision are registered types. The engine stores a numeric and a double precision both as REAL, and cannot tell them apart, so a literal next to one of them is cast to a double. PostgreSQL keeps all the digits of a numeric, so a literal that a double does not keep gives another answer: `n = '9007199254740993'` is true for a numeric column that holds 9007199254740992. A registered numeric stores the value exactly, and a registered double precision rounds it, as PostgreSQL does.
/// Fails with 0A000 when `ty` is a number that the engine stores as a double
/// and a double does not keep `literal` exactly.
fn check_a_double_keeps(literal: &str, ty: &Checked) -> Result<()> {
    let is_stored_as_a_double = ty.engine.is_some() && [FLOAT8, NUMERIC].contains(&ty.oid);
    if !is_stored_as_a_double || a_double_keeps(literal) {
        return Ok(());
    }
    Err(sqlstate_error(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        format!("the number \"{literal}\" has more digits than a double keeps, and the engine stores a numeric and a double precision as a double"),
        None,
    ))
}

/// Whether a double keeps the number `text` exactly: at most 15 significant
/// digits always do, and more only when the shortest text of the double is the
/// same number.
fn a_double_keeps(text: &str) -> bool {
    let Ok(value) = text.trim().parse::<f64>() else {
        return true;
    };
    let digits_of = |number: &str| -> (String, usize) {
        let number = number.trim_start_matches(['+', '-']);
        let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
        let fraction = fraction.trim_end_matches('0');
        let digits = format!("{whole}{fraction}");
        (digits.trim_start_matches('0').to_string(), fraction.len())
    };
    let (digits, fraction_digits) = digits_of(text.trim());
    if digits.trim_end_matches('0').len() <= 15 {
        return true;
    }
    if text.contains(['e', 'E']) {
        return false;
    }
    digits_of(&format!("{value}")) == (digits, fraction_digits)
}

/// Fails when `literal` is not a value of the number type `ty`.
fn check_number_literal(literal: &str, ty: &Checked) -> Result<()> {
    let type_name = pg_type_name(ty.oid).expect("an operand type is a row of pg_type");
    let Some((message, sqlstate)) = built_in_input_error(type_name, literal) else {
        return check_a_double_keeps(literal, ty);
    };
    let out_of_range = sqlstate == ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE;
    let is_engine_integer = ty.engine == Some(EngineType::Integer);
    if out_of_range && is_engine_integer && built_in_input_error("int8", literal).is_none() {
        return Ok(());
    }
    let sqlstate = if out_of_range {
        ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE
    } else {
        ERRCODE_INVALID_TEXT_REPRESENTATION
    };
    Err(sqlstate_error(sqlstate, message, None))
}

/// An operand whose type the rows of `OPERATORS` decide.
struct Checked {
    oid: i64,
    /// The type that a string literal next to the operand is cast to.
    cast_to: ast::Type,
    /// The engine type of the operand, or `None` for a registered type.
    engine: Option<EngineType>,
}

/// Each operand as a `Checked`, `None` for an operand that fits any type: a
/// string literal or a parameter. Gives `None` itself when an operand has no
/// type, or a type that `CHECKED_TYPES` does not name.
fn checked_operand_types(operands: &[OperandType]) -> Option<Vec<Option<Checked>>> {
    operands
        .iter()
        .map(|operand| match operand {
            OperandType::StringLiteral(_) | OperandType::Untyped => Some(None),
            OperandType::Registered(ty) => checked_registered_type(ty).map(Some),
            OperandType::Engine {
                ty,
                array_dimensions,
            } => checked_engine_type(*ty, *array_dimensions).map(Some),
            OperandType::Enum(_)
            | OperandType::Record
            | OperandType::Unnamed
            | OperandType::Null => None,
        })
        .collect()
}

fn checked_registered_type(ty: &ast::Type) -> Option<Checked> {
    let element = pg_type_oid(&ty.name).filter(|oid| CHECKED_TYPES.contains(oid))?;
    let oid = match ty.array_dimensions {
        0 => element,
        1 => array_type_oid(element)?,
        _ => return None,
    };
    Some(Checked {
        oid,
        cast_to: ty.clone(),
        engine: None,
    })
}

/// The oid of the array of the type `element` (`typarray` of its pg_type row),
/// `None` when it has no array.
fn array_type_oid(element: i64) -> Option<i64> {
    built_in_type(element)
        .map(|ty| i64::from(ty.catalog().typarray))
        .filter(|&oid| oid != 0)
}

/// FIXME(registered-types): An integer that has no registered type is taken to be an integer (int4), but it may be a bigint, such as count(*) or an integer written with more digits. So a string literal next to it is cast to bigint, and `check_number_literal` only refuses one out of the range of int4 when it is out of the range of int8. A type for each value replaces this.
fn checked_engine_type(ty: EngineType, array_dimensions: u32) -> Option<Checked> {
    let element = engine_type_oid(ty)?;
    let oid = match array_dimensions {
        0 => element,
        1 => array_type_oid(element)?,
        _ => return None,
    };
    let cast_to = match ty {
        EngineType::Integer => "bigint",
        _ => ty.sql_name(),
    };
    Some(Checked {
        oid,
        cast_to: ast::Type {
            namespace: None,
            name: cast_to.to_string(),
            size: None,
            array_dimensions,
        },
        engine: Some(ty),
    })
}

/// FIXME(registered-types): The engine type stands for several PostgreSQL types, and this takes the one that PostgreSQL gives a literal of that kind, or the widest: an integer may also be a bigint (`count(*)`), and a real may also be a real. A type for each value replaces this.
/// The PostgreSQL type that an engine type is taken to be, `None` for one that
/// `CHECKED_TYPES` does not name.
pub(crate) fn engine_type_oid(ty: EngineType) -> Option<i64> {
    match ty {
        EngineType::Integer => Some(INT4),
        EngineType::Real => Some(FLOAT8),
        EngineType::Decimal | EngineType::Number => Some(NUMERIC),
        EngineType::Text => Some(TEXT),
        EngineType::Blob => None,
    }
}

/// Fails with SQLSTATE 42883 when no row of `OPERATORS` named `op` takes
/// operands of these types.
fn check_operator(op: &str, types: &[Option<i64>], guesses: Guesses) -> Result<()> {
    if types.iter().all(Option::is_none) {
        return Ok(());
    }
    // FIXME(registered-types): See `fits`. A text operand that the engine typed may be a uuid or json value, so only its comparisons are decided.
    if guesses.text && types.contains(&Some(TEXT)) && !COMPARISONS.contains(&op) {
        return Ok(());
    }
    let takes_operands = |row: &Operator| match types {
        [right] => row.left == NONE && fits(*right, row.right, guesses.text),
        [left, right] => {
            row.left != NONE
                && fits(*left, row.left, guesses.text)
                && fits(*right, row.right, guesses.text)
                && polymorphic_types_agree(row, [*left, *right], guesses)
        }
        _ => false,
    };
    if OPERATORS
        .iter()
        .any(|row| row.name == op && takes_operands(row))
    {
        return Ok(());
    }
    let names: Vec<String> = types
        .iter()
        .map(|ty| match ty {
            Some(oid) => format_type(*oid, None),
            None => "unknown".to_string(),
        })
        .collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    Err(undefined_operator_of(op, &names))
}

/// FIXME(pg-catalog): `OPERATORS` has no rows for interval, time, arrays and enums, nor for the operators of inet other than its comparisons, and for a comparison of date with timestamp or timestamptz (which tursopg refuses with 0A000), so an operand of those types is not checked. Once pg_operator has all 799 rows, every operand is checked and a type with no row is an error.
/// FIXME(pg-catalog): The rule that regclass and regtype take the operators of oid is hand-coded here and in `fits`, `choose_operator` and `choose_list_operator`, by the type's name. PostgreSQL has no `pg_operator` rows for them: it takes those of oid through the binary-coercible `pg_cast` row from regclass to oid. A lookup of the implicit casts of `pg_cast` from an operand type to a type that has rows replaces this.
/// The types whose operators are decided by the rows of `OPERATORS`. Varchar
/// and bpchar have no rows of their own: they take the operators of text.
/// Regclass and regtype have none either: they take the operators of oid. Json has no rows,
/// because PostgreSQL has no comparison of json: a comparison with a json
/// operand finds no operator. Only the comparisons of json and jsonb are
/// decided here, and `jsonb - x` in `jsonb_operator_choice`. text[] is listed
/// for the row of `jsonb - text[]`.
const CHECKED_TYPES: [i64; 33] = [
    BOOL,
    BYTEA,
    CHAR,
    NAME,
    OID,
    REGCLASS,
    REGTYPE,
    INT2,
    INT4,
    INT8,
    FLOAT4,
    FLOAT8,
    NUMERIC,
    TEXT,
    BPCHAR,
    VARCHAR,
    ANYNONARRAY,
    ANYARRAY,
    ANYCOMPATIBLE,
    ANYCOMPATIBLEARRAY,
    DATE,
    TIME,
    TIMESTAMP,
    TIMESTAMPTZ,
    INTERVAL,
    UUID,
    CIDR,
    INET,
    MACADDR,
    MACADDR8,
    JSON,
    JSONB,
    TEXT_ARRAY,
];

/// FIXME(pg-catalog): This hand-codes the implicit casts of pg_cast, which is not filled yet: a type is taken to cast implicitly to every type of its typcategory. A lookup in a pg_cast table replaces this.
/// FIXME(pg-catalog): The engine gives the type text to a uuid, json or jsonb value that a function returns. So an operand that the engine typed text is taken to be of any string, network or user-defined type, and only its comparisons are decided: those types have other operators in pg_operator that are not rows here. A registered text is exact. A type for each value, from pg_type, replaces this.
/// Whether an operand of type `operand` may be given to an operator that
/// takes `expected`. `None` is an operand that fits any type.
fn fits(operand: Option<i64>, expected: i64, text_is_a_guess: bool) -> bool {
    if operand.is_some_and(|operand| operand == OID || is_oid_alias(operand)) || expected == OID {
        return fits_oid(operand, expected);
    }
    if is_polymorphic(expected) {
        return polymorphic_takes(expected, operand);
    }
    let expected_oid = expected;
    let expected = pg_type_category(expected);
    match operand {
        None => true,
        Some(operand) if pg_type_category(operand) == Some('D') && expected == Some('D') => {
            operand == expected_oid || implicitly_casts(operand, expected_oid)
        }
        Some(operand) if casts_implicitly(operand, expected_oid) => true,
        // PostgreSQL has no comparison of json, and no implicit cast from
        // json, so a json operand takes no row.
        Some(JSON) => false,
        Some(TEXT) if text_is_a_guess => matches!(expected, Some('S' | 'I' | 'U')),
        // The types of category U have no implicit casts between them.
        Some(CHAR) => implicitly_casts(CHAR, expected_oid),
        Some(operand) if expected_oid == CHAR => operand == CHAR,
        Some(operand) if expected == Some('U') => operand == expected_oid,
        Some(operand) => pg_type_category(operand) == expected,
    }
}

/// Whether `oid` is a polymorphic pseudo-type, which a row of `pg_operator`
/// takes in place of a type that its operands must agree on.
fn is_polymorphic(oid: i64) -> bool {
    matches!(
        oid,
        ANYARRAY
            | ANYELEMENT
            | ANYNONARRAY
            | ANYCOMPATIBLE
            | ANYCOMPATIBLEARRAY
            | ANYCOMPATIBLENONARRAY
    )
}

/// Whether an operand of type `operand`, of unknown type when it is `None`,
/// is one that the polymorphic pseudo-type `expected` takes: the array
/// pseudo-types take arrays, the nonarray ones take any other type, and the
/// element ones take any type.
fn polymorphic_takes(expected: i64, operand: Option<i64>) -> bool {
    let is_array = operand.is_some_and(|oid| pg_type_category(oid) == Some('A'));
    match expected {
        ANYARRAY | ANYCOMPATIBLEARRAY => operand.is_none() || is_array,
        ANYNONARRAY | ANYCOMPATIBLENONARRAY => !is_array,
        _ => true,
    }
}

/// Whether the operands of types `given` agree on the types that the
/// polymorphic pseudo-types of `row` stand for, as PostgreSQL resolves them in
/// `check_generic_type_consistency` and `select_common_type`: every anyarray
/// is one type, an anyelement is the element of it, and the anycompatible
/// operands and the elements of the anycompatiblearray operands have a common
/// type. An operand of unknown type agrees with any.
fn polymorphic_types_agree(row: &Operator, given: [Option<i64>; 2], guesses: Guesses) -> bool {
    let given = given.map(|oid| oid.filter(|&oid| !(guesses.text && oid == TEXT)));
    let element_of = |array: i64| built_in_array_element(array).map(|ty| ty.oid);
    let mut array_type = None;
    let mut element_type = None;
    let mut compatible = vec![];
    for (slot, given) in [row.left, row.right].into_iter().zip(given) {
        let Some(given) = given else {
            continue;
        };
        match slot {
            ANYARRAY if !guesses.types && array_type.is_some_and(|ty| ty != given) => return false,
            ANYARRAY => array_type = Some(given),
            ANYELEMENT if !guesses.types && element_type.is_some_and(|ty| ty != given) => {
                return false
            }
            ANYELEMENT => element_type = Some(given),
            ANYCOMPATIBLE => compatible.push(Some(given)),
            ANYCOMPATIBLEARRAY => compatible.push(element_of(given)),
            _ => {}
        }
    }
    if let (Some(array), Some(element)) = (array_type, element_type) {
        if !guesses.types && element_of(array).is_some_and(|ty| ty != element) {
            return false;
        }
    }
    select_common_type(&compatible).is_ok()
}

/// Whether an operand is the text that the engine gives a value of a type it
/// does not know, and not a value of the registered text.
fn text_is_a_guess(types: &[Option<Checked>]) -> bool {
    types
        .iter()
        .flatten()
        .any(|ty| ty.oid == TEXT && ty.engine.is_some())
}

/// What the types of the operands of an operator may only be guesses of.
#[derive(Clone, Copy)]
struct Guesses {
    /// An operand is the text of the engine, which may be another type.
    text: bool,
    /// An operand has a type of the engine, which stands for several types.
    types: bool,
}

fn guesses(types: &[Option<Checked>]) -> Guesses {
    Guesses {
        text: text_is_a_guess(types),
        types: types.iter().flatten().any(|ty| ty.engine.is_some()),
    }
}

/// Whether the type is one of the reg types that take the operators of oid.
fn is_oid_alias(oid: i64) -> bool {
    oid == REGCLASS || oid == REGTYPE
}

/// An oid and a reg type have the same typcategory as the integers but take
/// none of their operators, so an operator that takes an oid fits an operand
/// that casts to oid implicitly, and no other operator fits them.
fn fits_oid(operand: Option<i64>, expected: i64) -> bool {
    expected == OID && operand.is_none_or(|operand| implicitly_casts(operand, OID))
}

/// Whether casting `operand`, an operand of unknown type when it is `None`, to
/// the type `wanted` changes the value the engine holds: it wraps a negative
/// integer around, or it turns a numeric, which the engine holds as a stored
/// numeric, into a float.
fn casts_wrapping(operand: Option<&Checked>, wanted: i64) -> bool {
    if operand.is_some_and(|operand| {
        operand.engine.is_none() && operand.oid == NUMERIC && [FLOAT4, FLOAT8].contains(&wanted)
    }) {
        return true;
    }
    let source = match operand {
        Some(operand) => match cast_type_of(operand.oid) {
            Some(source) => Some(source),
            None => return false,
        },
        None => None,
    };
    cast_type_of(wanted).is_some_and(|target| wraps_negative_integers(source, target))
}

/// Whether the type `oid` is the preferred type of its category (`typispreferred`
/// of its pg_type row).
fn is_preferred_type(oid: i64) -> bool {
    crate::pg_type::built_in_type(oid).is_some_and(|ty| ty.catalog().typispreferred)
}

fn cast_type_of(oid: i64) -> Option<CastType> {
    CastType::from_name(pg_type_name(oid)?)
}

/// Whether a value of the type `from` converts to the type `to` with an
/// implicit cast: the rows of `pg_cast` of `casts.rs` for the types that have
/// them, and `IMPLICIT_CASTS` for the others.
fn implicitly_casts(from: i64, to: i64) -> bool {
    from == to
        || (is_polymorphic(to) && polymorphic_takes(to, Some(from)))
        || casts_implicitly(from, to)
        || matches!(
            (cast_type_of(from), cast_type_of(to)),
            (Some(source), Some(target))
                if resolve(source, target, CastContext::Implicit).is_ok()
        )
}

const COMPARISONS: [&str; 6] = ["=", "<>", "<", "<=", ">", ">="];

const NONE: i64 = 0;
pub(crate) const BOOL: i64 = 16;
pub(crate) const BYTEA: i64 = 17;
const CHAR: i64 = 18;
const INT8: i64 = 20;
const INT2: i64 = 21;
pub(crate) const INT4: i64 = 23;
const NAME: i64 = 19;
pub(crate) const TEXT: i64 = 25;
const OID: i64 = 26;
const JSON: i64 = 114;
const REGCLASS: i64 = 2205;
const REGTYPE: i64 = 2206;
const FLOAT4: i64 = 700;
pub(crate) const FLOAT8: i64 = 701;
const CIDR: i64 = 650;
const MACADDR8: i64 = 774;
const MACADDR: i64 = 829;
const INET: i64 = 869;
const DATE: i64 = 1082;
const TIME: i64 = 1083;
const TIMESTAMP: i64 = 1114;
const TIMESTAMPTZ: i64 = 1184;
const INTERVAL: i64 = 1186;
pub(crate) const NUMERIC: i64 = 1700;
const UUID: i64 = 2950;
const JSONB: i64 = 3802;
const BPCHAR: i64 = 1042;
const ANYNONARRAY: i64 = 2776;
const ANYARRAY: i64 = 2277;
const ANYELEMENT: i64 = 2283;
const ANYCOMPATIBLE: i64 = 5077;
const ANYCOMPATIBLEARRAY: i64 = 5078;
const ANYCOMPATIBLENONARRAY: i64 = 5079;
const VARCHAR: i64 = 1043;
const TEXT_ARRAY: i64 = 1009;

macro_rules! operators {
    ($((
        $oid:literal, $name:literal, $left:ident, $right:ident, $result:ident,
        $commutator:literal, $negator:literal, $can_merge:literal, $can_hash:literal
    ),)*) => {
        &[$(Operator {
            oid: $oid,
            name: $name,
            left: $left,
            right: $right,
            result: $result,
            commutator: $commutator,
            negator: $negator,
            can_merge: $can_merge,
            can_hash: $can_hash,
        }),*]
    };
}

/// The rows as PostgreSQL 18 has them: oid, oprname, oprleft, oprright,
/// oprresult, oprcom, oprnegate, oprcanmerge and oprcanhash.
#[rustfmt::skip]
pub(crate) const OPERATORS: &[Operator] = operators![
    (15, "=", INT4, INT8, BOOL, 416, 36, true, true),
    (36, "<>", INT4, INT8, BOOL, 417, 15, false, false),
    (37, "<", INT4, INT8, BOOL, 419, 82, false, false),
    (58, "<", BOOL, BOOL, BOOL, 59, 1695, false, false),
    (59, ">", BOOL, BOOL, BOOL, 58, 1694, false, false),
    (76, ">", INT4, INT8, BOOL, 418, 80, false, false),
    (80, "<=", INT4, INT8, BOOL, 430, 76, false, false),
    (82, ">=", INT4, INT8, BOOL, 420, 37, false, false),
    (85, "<>", BOOL, BOOL, BOOL, 85, 91, false, false),
    (91, "=", BOOL, BOOL, BOOL, 91, 85, true, true),
    (92, "=", CHAR, CHAR, BOOL, 92, 630, true, true),
    (93, "=", NAME, NAME, BOOL, 93, 643, true, true),
    (94, "=", INT2, INT2, BOOL, 94, 519, true, true),
    (95, "<", INT2, INT2, BOOL, 520, 524, false, false),
    (96, "=", INT4, INT4, BOOL, 96, 518, true, true),
    (97, "<", INT4, INT4, BOOL, 521, 525, false, false),
    (98, "=", TEXT, TEXT, BOOL, 98, 531, true, true),
    (254, "=", NAME, TEXT, BOOL, 260, 259, true, true),
    (255, "<", NAME, TEXT, BOOL, 264, 257, false, false),
    (256, "<=", NAME, TEXT, BOOL, 263, 258, false, false),
    (257, ">=", NAME, TEXT, BOOL, 262, 255, false, false),
    (258, ">", NAME, TEXT, BOOL, 261, 256, false, false),
    (259, "<>", NAME, TEXT, BOOL, 265, 254, false, false),
    (260, "=", TEXT, NAME, BOOL, 254, 265, true, true),
    (261, "<", TEXT, NAME, BOOL, 258, 263, false, false),
    (262, "<=", TEXT, NAME, BOOL, 257, 264, false, false),
    (263, ">=", TEXT, NAME, BOOL, 256, 261, false, false),
    (264, ">", TEXT, NAME, BOOL, 255, 262, false, false),
    (265, "<>", TEXT, NAME, BOOL, 259, 260, false, false),
    (349, "||", ANYCOMPATIBLEARRAY, ANYCOMPATIBLE, ANYCOMPATIBLEARRAY, 0, 0, false, false),
    (374, "||", ANYCOMPATIBLE, ANYCOMPATIBLEARRAY, ANYCOMPATIBLEARRAY, 0, 0, false, false),
    (375, "||", ANYCOMPATIBLEARRAY, ANYCOMPATIBLEARRAY, ANYCOMPATIBLEARRAY, 0, 0, false, false),
    (410, "=", INT8, INT8, BOOL, 410, 411, true, true),
    (411, "<>", INT8, INT8, BOOL, 411, 410, false, false),
    (412, "<", INT8, INT8, BOOL, 413, 415, false, false),
    (413, ">", INT8, INT8, BOOL, 412, 414, false, false),
    (414, "<=", INT8, INT8, BOOL, 415, 413, false, false),
    (415, ">=", INT8, INT8, BOOL, 414, 412, false, false),
    (416, "=", INT8, INT4, BOOL, 15, 417, true, true),
    (417, "<>", INT8, INT4, BOOL, 36, 416, false, false),
    (418, "<", INT8, INT4, BOOL, 76, 430, false, false),
    (419, ">", INT8, INT4, BOOL, 37, 420, false, false),
    (420, "<=", INT8, INT4, BOOL, 82, 419, false, false),
    (430, ">=", INT8, INT4, BOOL, 80, 418, false, false),
    (439, "%", INT8, INT8, INT8, 0, 0, false, false),
    (484, "-", NONE, INT8, INT8, 0, 0, false, false),
    (514, "*", INT4, INT4, INT4, 514, 0, false, false),
    (518, "<>", INT4, INT4, BOOL, 518, 96, false, false),
    (519, "<>", INT2, INT2, BOOL, 519, 94, false, false),
    (520, ">", INT2, INT2, BOOL, 95, 522, false, false),
    (521, ">", INT4, INT4, BOOL, 97, 523, false, false),
    (522, "<=", INT2, INT2, BOOL, 524, 520, false, false),
    (523, "<=", INT4, INT4, BOOL, 525, 521, false, false),
    (524, ">=", INT2, INT2, BOOL, 522, 95, false, false),
    (525, ">=", INT4, INT4, BOOL, 523, 97, false, false),
    (526, "*", INT2, INT2, INT2, 526, 0, false, false),
    (527, "/", INT2, INT2, INT2, 0, 0, false, false),
    (528, "/", INT4, INT4, INT4, 0, 0, false, false),
    (529, "%", INT2, INT2, INT2, 0, 0, false, false),
    (530, "%", INT4, INT4, INT4, 0, 0, false, false),
    (531, "<>", TEXT, TEXT, BOOL, 531, 98, false, false),
    (532, "=", INT2, INT4, BOOL, 533, 538, true, true),
    (533, "=", INT4, INT2, BOOL, 532, 539, true, true),
    (534, "<", INT2, INT4, BOOL, 537, 542, false, false),
    (535, "<", INT4, INT2, BOOL, 536, 543, false, false),
    (536, ">", INT2, INT4, BOOL, 535, 540, false, false),
    (537, ">", INT4, INT2, BOOL, 534, 541, false, false),
    (538, "<>", INT2, INT4, BOOL, 539, 532, false, false),
    (539, "<>", INT4, INT2, BOOL, 538, 533, false, false),
    (540, "<=", INT2, INT4, BOOL, 543, 536, false, false),
    (541, "<=", INT4, INT2, BOOL, 542, 537, false, false),
    (542, ">=", INT2, INT4, BOOL, 541, 534, false, false),
    (543, ">=", INT4, INT2, BOOL, 540, 535, false, false),
    (544, "*", INT2, INT4, INT4, 545, 0, false, false),
    (545, "*", INT4, INT2, INT4, 544, 0, false, false),
    (546, "/", INT2, INT4, INT4, 0, 0, false, false),
    (547, "/", INT4, INT2, INT4, 0, 0, false, false),
    (550, "+", INT2, INT2, INT2, 550, 0, false, false),
    (551, "+", INT4, INT4, INT4, 551, 0, false, false),
    (552, "+", INT2, INT4, INT4, 553, 0, false, false),
    (553, "+", INT4, INT2, INT4, 552, 0, false, false),
    (554, "-", INT2, INT2, INT2, 0, 0, false, false),
    (555, "-", INT4, INT4, INT4, 0, 0, false, false),
    (556, "-", INT2, INT4, INT4, 0, 0, false, false),
    (557, "-", INT4, INT2, INT4, 0, 0, false, false),
    (558, "-", NONE, INT4, INT4, 0, 0, false, false),
    (559, "-", NONE, INT2, INT2, 0, 0, false, false),
    (584, "-", NONE, FLOAT4, FLOAT4, 0, 0, false, false),
    (585, "-", NONE, FLOAT8, FLOAT8, 0, 0, false, false),
    (586, "+", FLOAT4, FLOAT4, FLOAT4, 586, 0, false, false),
    (587, "-", FLOAT4, FLOAT4, FLOAT4, 0, 0, false, false),
    (588, "/", FLOAT4, FLOAT4, FLOAT4, 0, 0, false, false),
    (589, "*", FLOAT4, FLOAT4, FLOAT4, 589, 0, false, false),
    (591, "+", FLOAT8, FLOAT8, FLOAT8, 591, 0, false, false),
    (592, "-", FLOAT8, FLOAT8, FLOAT8, 0, 0, false, false),
    (593, "/", FLOAT8, FLOAT8, FLOAT8, 0, 0, false, false),
    (594, "*", FLOAT8, FLOAT8, FLOAT8, 594, 0, false, false),
    (607, "=", OID, OID, BOOL, 607, 608, true, true),
    (608, "<>", OID, OID, BOOL, 608, 607, false, false),
    (609, "<", OID, OID, BOOL, 610, 612, false, false),
    (610, ">", OID, OID, BOOL, 609, 611, false, false),
    (611, "<=", OID, OID, BOOL, 612, 610, false, false),
    (612, ">=", OID, OID, BOOL, 611, 609, false, false),
    (620, "=", FLOAT4, FLOAT4, BOOL, 620, 621, true, true),
    (621, "<>", FLOAT4, FLOAT4, BOOL, 621, 620, false, false),
    (622, "<", FLOAT4, FLOAT4, BOOL, 623, 625, false, false),
    (623, ">", FLOAT4, FLOAT4, BOOL, 622, 624, false, false),
    (624, "<=", FLOAT4, FLOAT4, BOOL, 625, 623, false, false),
    (625, ">=", FLOAT4, FLOAT4, BOOL, 624, 622, false, false),
    (630, "<>", CHAR, CHAR, BOOL, 630, 92, false, false),
    (631, "<", CHAR, CHAR, BOOL, 633, 634, false, false),
    (632, "<=", CHAR, CHAR, BOOL, 634, 633, false, false),
    (633, ">", CHAR, CHAR, BOOL, 631, 632, false, false),
    (634, ">=", CHAR, CHAR, BOOL, 632, 631, false, false),
    (639, "~", NAME, TEXT, BOOL, 0, 640, false, false),
    (640, "!~", NAME, TEXT, BOOL, 0, 639, false, false),
    (641, "~", TEXT, TEXT, BOOL, 0, 642, false, false),
    (642, "!~", TEXT, TEXT, BOOL, 0, 641, false, false),
    (643, "<>", NAME, NAME, BOOL, 643, 93, false, false),
    (654, "||", TEXT, TEXT, TEXT, 0, 0, false, false),
    (660, "<", NAME, NAME, BOOL, 662, 663, false, false),
    (661, "<=", NAME, NAME, BOOL, 663, 662, false, false),
    (662, ">", NAME, NAME, BOOL, 660, 661, false, false),
    (663, ">=", NAME, NAME, BOOL, 661, 660, false, false),
    (664, "<", TEXT, TEXT, BOOL, 666, 667, false, false),
    (665, "<=", TEXT, TEXT, BOOL, 667, 666, false, false),
    (666, ">", TEXT, TEXT, BOOL, 664, 665, false, false),
    (667, ">=", TEXT, TEXT, BOOL, 665, 664, false, false),
    (670, "=", FLOAT8, FLOAT8, BOOL, 670, 671, true, true),
    (671, "<>", FLOAT8, FLOAT8, BOOL, 671, 670, false, false),
    (672, "<", FLOAT8, FLOAT8, BOOL, 674, 675, false, false),
    (673, "<=", FLOAT8, FLOAT8, BOOL, 675, 674, false, false),
    (674, ">", FLOAT8, FLOAT8, BOOL, 672, 673, false, false),
    (675, ">=", FLOAT8, FLOAT8, BOOL, 673, 672, false, false),
    (684, "+", INT8, INT8, INT8, 684, 0, false, false),
    (685, "-", INT8, INT8, INT8, 0, 0, false, false),
    (686, "*", INT8, INT8, INT8, 686, 0, false, false),
    (687, "/", INT8, INT8, INT8, 0, 0, false, false),
    (688, "+", INT8, INT4, INT8, 692, 0, false, false),
    (689, "-", INT8, INT4, INT8, 0, 0, false, false),
    (690, "*", INT8, INT4, INT8, 694, 0, false, false),
    (691, "/", INT8, INT4, INT8, 0, 0, false, false),
    (692, "+", INT4, INT8, INT8, 688, 0, false, false),
    (693, "-", INT4, INT8, INT8, 0, 0, false, false),
    (694, "*", INT4, INT8, INT8, 690, 0, false, false),
    (695, "/", INT4, INT8, INT8, 0, 0, false, false),
    (818, "+", INT8, INT2, INT8, 822, 0, false, false),
    (819, "-", INT8, INT2, INT8, 0, 0, false, false),
    (820, "*", INT8, INT2, INT8, 824, 0, false, false),
    (821, "/", INT8, INT2, INT8, 0, 0, false, false),
    (822, "+", INT2, INT8, INT8, 818, 0, false, false),
    (823, "-", INT2, INT8, INT8, 0, 0, false, false),
    (824, "*", INT2, INT8, INT8, 820, 0, false, false),
    (825, "/", INT2, INT8, INT8, 0, 0, false, false),
    (1054, "=", BPCHAR, BPCHAR, BOOL, 1054, 1057, true, true),
    (1057, "<>", BPCHAR, BPCHAR, BOOL, 1057, 1054, false, false),
    (1058, "<", BPCHAR, BPCHAR, BOOL, 1060, 1061, false, false),
    (1059, "<=", BPCHAR, BPCHAR, BOOL, 1061, 1060, false, false),
    (1060, ">", BPCHAR, BPCHAR, BOOL, 1058, 1059, false, false),
    (1061, ">=", BPCHAR, BPCHAR, BOOL, 1059, 1058, false, false),
    (1070, "=", ANYARRAY, ANYARRAY, BOOL, 1070, 1071, true, true),
    (1071, "<>", ANYARRAY, ANYARRAY, BOOL, 1071, 1070, false, false),
    (1072, "<", ANYARRAY, ANYARRAY, BOOL, 1073, 1075, false, false),
    (1073, ">", ANYARRAY, ANYARRAY, BOOL, 1072, 1074, false, false),
    (1074, "<=", ANYARRAY, ANYARRAY, BOOL, 1075, 1073, false, false),
    (1075, ">=", ANYARRAY, ANYARRAY, BOOL, 1074, 1072, false, false),
    (1076, "+", DATE, INTERVAL, TIMESTAMP, 2551, 0, false, false),
    (1077, "-", DATE, INTERVAL, TIMESTAMP, 0, 0, false, false),
    (1093, "=", DATE, DATE, BOOL, 1093, 1094, true, true),
    (1094, "<>", DATE, DATE, BOOL, 1094, 1093, false, false),
    (1095, "<", DATE, DATE, BOOL, 1097, 1098, false, false),
    (1096, "<=", DATE, DATE, BOOL, 1098, 1097, false, false),
    (1097, ">", DATE, DATE, BOOL, 1095, 1096, false, false),
    (1098, ">=", DATE, DATE, BOOL, 1096, 1095, false, false),
    (1099, "-", DATE, DATE, INT4, 0, 0, false, false),
    (1100, "+", DATE, INT4, DATE, 2555, 0, false, false),
    (1101, "-", DATE, INT4, DATE, 0, 0, false, false),
    (1108, "=", TIME, TIME, BOOL, 1108, 1109, true, true),
    (1109, "<>", TIME, TIME, BOOL, 1109, 1108, false, false),
    (1110, "<", TIME, TIME, BOOL, 1112, 1113, false, false),
    (1111, "<=", TIME, TIME, BOOL, 1113, 1112, false, false),
    (1112, ">", TIME, TIME, BOOL, 1110, 1111, false, false),
    (1113, ">=", TIME, TIME, BOOL, 1111, 1110, false, false),
    (1116, "+", FLOAT4, FLOAT8, FLOAT8, 1126, 0, false, false),
    (1117, "-", FLOAT4, FLOAT8, FLOAT8, 0, 0, false, false),
    (1118, "/", FLOAT4, FLOAT8, FLOAT8, 0, 0, false, false),
    (1119, "*", FLOAT4, FLOAT8, FLOAT8, 1129, 0, false, false),
    (1120, "=", FLOAT4, FLOAT8, BOOL, 1130, 1121, true, true),
    (1121, "<>", FLOAT4, FLOAT8, BOOL, 1131, 1120, false, false),
    (1122, "<", FLOAT4, FLOAT8, BOOL, 1133, 1125, false, false),
    (1123, ">", FLOAT4, FLOAT8, BOOL, 1132, 1124, false, false),
    (1124, "<=", FLOAT4, FLOAT8, BOOL, 1135, 1123, false, false),
    (1125, ">=", FLOAT4, FLOAT8, BOOL, 1134, 1122, false, false),
    (1126, "+", FLOAT8, FLOAT4, FLOAT8, 1116, 0, false, false),
    (1127, "-", FLOAT8, FLOAT4, FLOAT8, 0, 0, false, false),
    (1128, "/", FLOAT8, FLOAT4, FLOAT8, 0, 0, false, false),
    (1129, "*", FLOAT8, FLOAT4, FLOAT8, 1119, 0, false, false),
    (1130, "=", FLOAT8, FLOAT4, BOOL, 1120, 1131, true, true),
    (1131, "<>", FLOAT8, FLOAT4, BOOL, 1121, 1130, false, false),
    (1132, "<", FLOAT8, FLOAT4, BOOL, 1123, 1135, false, false),
    (1133, ">", FLOAT8, FLOAT4, BOOL, 1122, 1134, false, false),
    (1134, "<=", FLOAT8, FLOAT4, BOOL, 1125, 1133, false, false),
    (1135, ">=", FLOAT8, FLOAT4, BOOL, 1124, 1132, false, false),
    (931, "<<", INET, INET, BOOL, 933, 0, false, false),
    (932, "<<=", INET, INET, BOOL, 934, 0, false, false),
    (933, ">>", INET, INET, BOOL, 931, 0, false, false),
    (934, ">>=", INET, INET, BOOL, 932, 0, false, false),
    (1201, "=", INET, INET, BOOL, 1201, 1202, true, true),
    (1202, "<>", INET, INET, BOOL, 1202, 1201, false, false),
    (1203, "<", INET, INET, BOOL, 1205, 1206, false, false),
    (1204, "<=", INET, INET, BOOL, 1206, 1205, false, false),
    (1205, ">", INET, INET, BOOL, 1203, 1204, false, false),
    (1206, ">=", INET, INET, BOOL, 1204, 1203, false, false),
    (1207, "~~", NAME, TEXT, BOOL, 0, 1208, false, false),
    (1208, "!~~", NAME, TEXT, BOOL, 0, 1207, false, false),
    (1209, "~~", TEXT, TEXT, BOOL, 0, 1210, false, false),
    (1210, "!~~", TEXT, TEXT, BOOL, 0, 1209, false, false),
    (1211, "~~", BPCHAR, TEXT, BOOL, 0, 1212, false, false),
    (1212, "!~~", BPCHAR, TEXT, BOOL, 0, 1211, false, false),
    (1220, "=", MACADDR, MACADDR, BOOL, 1220, 1221, true, true),
    (1221, "<>", MACADDR, MACADDR, BOOL, 1221, 1220, false, false),
    (1222, "<", MACADDR, MACADDR, BOOL, 1224, 1225, false, false),
    (1223, "<=", MACADDR, MACADDR, BOOL, 1225, 1224, false, false),
    (1224, ">", MACADDR, MACADDR, BOOL, 1222, 1223, false, false),
    (1225, ">=", MACADDR, MACADDR, BOOL, 1223, 1222, false, false),
    (1226, "~*", NAME, TEXT, BOOL, 0, 1227, false, false),
    (1227, "!~*", NAME, TEXT, BOOL, 0, 1226, false, false),
    (1228, "~*", TEXT, TEXT, BOOL, 0, 1229, false, false),
    (1229, "!~*", TEXT, TEXT, BOOL, 0, 1228, false, false),
    (1320, "=", TIMESTAMPTZ, TIMESTAMPTZ, BOOL, 1320, 1321, true, true),
    (1321, "<>", TIMESTAMPTZ, TIMESTAMPTZ, BOOL, 1321, 1320, false, false),
    (1322, "<", TIMESTAMPTZ, TIMESTAMPTZ, BOOL, 1324, 1325, false, false),
    (1323, "<=", TIMESTAMPTZ, TIMESTAMPTZ, BOOL, 1325, 1324, false, false),
    (1324, ">", TIMESTAMPTZ, TIMESTAMPTZ, BOOL, 1322, 1323, false, false),
    (1325, ">=", TIMESTAMPTZ, TIMESTAMPTZ, BOOL, 1323, 1322, false, false),
    (1327, "+", TIMESTAMPTZ, INTERVAL, TIMESTAMPTZ, 2554, 0, false, false),
    (1328, "-", TIMESTAMPTZ, TIMESTAMPTZ, INTERVAL, 0, 0, false, false),
    (1329, "-", TIMESTAMPTZ, INTERVAL, TIMESTAMPTZ, 0, 0, false, false),
    (1330, "=", INTERVAL, INTERVAL, BOOL, 1330, 1331, true, true),
    (1331, "<>", INTERVAL, INTERVAL, BOOL, 1331, 1330, false, false),
    (1332, "<", INTERVAL, INTERVAL, BOOL, 1334, 1335, false, false),
    (1333, "<=", INTERVAL, INTERVAL, BOOL, 1335, 1334, false, false),
    (1334, ">", INTERVAL, INTERVAL, BOOL, 1332, 1333, false, false),
    (1335, ">=", INTERVAL, INTERVAL, BOOL, 1333, 1332, false, false),
    (1336, "-", NONE, INTERVAL, INTERVAL, 0, 0, false, false),
    (1337, "+", INTERVAL, INTERVAL, INTERVAL, 1337, 0, false, false),
    (1338, "-", INTERVAL, INTERVAL, INTERVAL, 0, 0, false, false),
    (1360, "+", DATE, TIME, TIMESTAMP, 1363, 0, false, false),
    (1363, "+", TIME, DATE, TIMESTAMP, 1360, 0, false, false),
    (1399, "-", TIME, TIME, INTERVAL, 0, 0, false, false),
    (1583, "*", INTERVAL, FLOAT8, INTERVAL, 1584, 0, false, false),
    (1584, "*", FLOAT8, INTERVAL, INTERVAL, 1583, 0, false, false),
    (1585, "/", INTERVAL, FLOAT8, INTERVAL, 0, 0, false, false),
    (1625, "~~*", NAME, TEXT, BOOL, 0, 1626, false, false),
    (1626, "!~~*", NAME, TEXT, BOOL, 0, 1625, false, false),
    (1627, "~~*", TEXT, TEXT, BOOL, 0, 1628, false, false),
    (1628, "!~~*", TEXT, TEXT, BOOL, 0, 1627, false, false),
    (1629, "~~*", BPCHAR, TEXT, BOOL, 0, 1630, false, false),
    (1630, "!~~*", BPCHAR, TEXT, BOOL, 0, 1629, false, false),
    (1694, "<=", BOOL, BOOL, BOOL, 1695, 59, false, false),
    (1695, ">=", BOOL, BOOL, BOOL, 1694, 58, false, false),
    (1751, "-", NONE, NUMERIC, NUMERIC, 0, 0, false, false),
    (1752, "=", NUMERIC, NUMERIC, BOOL, 1752, 1753, true, true),
    (1753, "<>", NUMERIC, NUMERIC, BOOL, 1753, 1752, false, false),
    (1754, "<", NUMERIC, NUMERIC, BOOL, 1756, 1757, false, false),
    (1755, "<=", NUMERIC, NUMERIC, BOOL, 1757, 1756, false, false),
    (1756, ">", NUMERIC, NUMERIC, BOOL, 1754, 1755, false, false),
    (1757, ">=", NUMERIC, NUMERIC, BOOL, 1755, 1754, false, false),
    (1758, "+", NUMERIC, NUMERIC, NUMERIC, 1758, 0, false, false),
    (1759, "-", NUMERIC, NUMERIC, NUMERIC, 0, 0, false, false),
    (1760, "*", NUMERIC, NUMERIC, NUMERIC, 1760, 0, false, false),
    (1761, "/", NUMERIC, NUMERIC, NUMERIC, 0, 0, false, false),
    (1762, "%", NUMERIC, NUMERIC, NUMERIC, 0, 0, false, false),
    (1800, "+", TIME, INTERVAL, TIME, 1849, 0, false, false),
    (1801, "-", TIME, INTERVAL, TIME, 0, 0, false, false),
    (1849, "+", INTERVAL, TIME, TIME, 1800, 0, false, false),
    (1862, "=", INT2, INT8, BOOL, 1868, 1863, true, true),
    (1863, "<>", INT2, INT8, BOOL, 1869, 1862, false, false),
    (1864, "<", INT2, INT8, BOOL, 1871, 1867, false, false),
    (1865, ">", INT2, INT8, BOOL, 1870, 1866, false, false),
    (1866, "<=", INT2, INT8, BOOL, 1873, 1865, false, false),
    (1867, ">=", INT2, INT8, BOOL, 1872, 1864, false, false),
    (1868, "=", INT8, INT2, BOOL, 1862, 1869, true, true),
    (1869, "<>", INT8, INT2, BOOL, 1863, 1868, false, false),
    (1870, "<", INT8, INT2, BOOL, 1865, 1873, false, false),
    (1871, ">", INT8, INT2, BOOL, 1864, 1872, false, false),
    (1872, "<=", INT8, INT2, BOOL, 1867, 1871, false, false),
    (1873, ">=", INT8, INT2, BOOL, 1866, 1870, false, false),
    (1874, "&", INT2, INT2, INT2, 1874, 0, false, false),
    (1875, "|", INT2, INT2, INT2, 1875, 0, false, false),
    (1877, "~", NONE, INT2, INT2, 0, 0, false, false),
    (1878, "<<", INT2, INT4, INT2, 0, 0, false, false),
    (1879, ">>", INT2, INT4, INT2, 0, 0, false, false),
    (1880, "&", INT4, INT4, INT4, 1880, 0, false, false),
    (1881, "|", INT4, INT4, INT4, 1881, 0, false, false),
    (1883, "~", NONE, INT4, INT4, 0, 0, false, false),
    (1884, "<<", INT4, INT4, INT4, 0, 0, false, false),
    (1885, ">>", INT4, INT4, INT4, 0, 0, false, false),
    (1886, "&", INT8, INT8, INT8, 1886, 0, false, false),
    (1887, "|", INT8, INT8, INT8, 1887, 0, false, false),
    (1889, "~", NONE, INT8, INT8, 0, 0, false, false),
    (1890, "<<", INT8, INT4, INT8, 0, 0, false, false),
    (1891, ">>", INT8, INT4, INT8, 0, 0, false, false),
    (1916, "+", NONE, INT8, INT8, 0, 0, false, false),
    (1917, "+", NONE, INT2, INT2, 0, 0, false, false),
    (1918, "+", NONE, INT4, INT4, 0, 0, false, false),
    (1919, "+", NONE, FLOAT4, FLOAT4, 0, 0, false, false),
    (1920, "+", NONE, FLOAT8, FLOAT8, 0, 0, false, false),
    (1921, "+", NONE, NUMERIC, NUMERIC, 0, 0, false, false),
    (1955, "=", BYTEA, BYTEA, BOOL, 1955, 1956, true, true),
    (1956, "<>", BYTEA, BYTEA, BOOL, 1956, 1955, false, false),
    (1957, "<", BYTEA, BYTEA, BOOL, 1959, 1960, false, false),
    (1958, "<=", BYTEA, BYTEA, BOOL, 1960, 1959, false, false),
    (1959, ">", BYTEA, BYTEA, BOOL, 1957, 1958, false, false),
    (1960, ">=", BYTEA, BYTEA, BOOL, 1958, 1957, false, false),
    (2016, "~~", BYTEA, BYTEA, BOOL, 0, 2017, false, false),
    (2017, "!~~", BYTEA, BYTEA, BOOL, 0, 2016, false, false),
    (2018, "||", BYTEA, BYTEA, BYTEA, 0, 0, false, false),
    (2060, "=", TIMESTAMP, TIMESTAMP, BOOL, 2060, 2061, true, true),
    (2061, "<>", TIMESTAMP, TIMESTAMP, BOOL, 2061, 2060, false, false),
    (2062, "<", TIMESTAMP, TIMESTAMP, BOOL, 2064, 2065, false, false),
    (2063, "<=", TIMESTAMP, TIMESTAMP, BOOL, 2065, 2064, false, false),
    (2064, ">", TIMESTAMP, TIMESTAMP, BOOL, 2062, 2063, false, false),
    (2065, ">=", TIMESTAMP, TIMESTAMP, BOOL, 2063, 2062, false, false),
    (2066, "+", TIMESTAMP, INTERVAL, TIMESTAMP, 2553, 0, false, false),
    (2067, "-", TIMESTAMP, TIMESTAMP, INTERVAL, 0, 0, false, false),
    (2068, "-", TIMESTAMP, INTERVAL, TIMESTAMP, 0, 0, false, false),
    (2345, "<", DATE, TIMESTAMP, BOOL, 2375, 2348, false, false),
    (2346, "<=", DATE, TIMESTAMP, BOOL, 2374, 2349, false, false),
    (2347, "=", DATE, TIMESTAMP, BOOL, 2373, 2350, true, false),
    (2348, ">=", DATE, TIMESTAMP, BOOL, 2372, 2345, false, false),
    (2349, ">", DATE, TIMESTAMP, BOOL, 2371, 2346, false, false),
    (2350, "<>", DATE, TIMESTAMP, BOOL, 2376, 2347, false, false),
    (2358, "<", DATE, TIMESTAMPTZ, BOOL, 2388, 2361, false, false),
    (2359, "<=", DATE, TIMESTAMPTZ, BOOL, 2387, 2362, false, false),
    (2360, "=", DATE, TIMESTAMPTZ, BOOL, 2386, 2363, true, false),
    (2361, ">=", DATE, TIMESTAMPTZ, BOOL, 2385, 2358, false, false),
    (2362, ">", DATE, TIMESTAMPTZ, BOOL, 2384, 2359, false, false),
    (2363, "<>", DATE, TIMESTAMPTZ, BOOL, 2389, 2360, false, false),
    (2371, "<", TIMESTAMP, DATE, BOOL, 2349, 2374, false, false),
    (2372, "<=", TIMESTAMP, DATE, BOOL, 2348, 2375, false, false),
    (2373, "=", TIMESTAMP, DATE, BOOL, 2347, 2376, true, false),
    (2374, ">=", TIMESTAMP, DATE, BOOL, 2346, 2371, false, false),
    (2375, ">", TIMESTAMP, DATE, BOOL, 2345, 2372, false, false),
    (2376, "<>", TIMESTAMP, DATE, BOOL, 2350, 2373, false, false),
    (2384, "<", TIMESTAMPTZ, DATE, BOOL, 2362, 2387, false, false),
    (2385, "<=", TIMESTAMPTZ, DATE, BOOL, 2361, 2388, false, false),
    (2386, "=", TIMESTAMPTZ, DATE, BOOL, 2360, 2389, true, false),
    (2387, ">=", TIMESTAMPTZ, DATE, BOOL, 2359, 2384, false, false),
    (2388, ">", TIMESTAMPTZ, DATE, BOOL, 2358, 2385, false, false),
    (2389, "<>", TIMESTAMPTZ, DATE, BOOL, 2363, 2386, false, false),
    (2534, "<", TIMESTAMP, TIMESTAMPTZ, BOOL, 2544, 2537, false, false),
    (2535, "<=", TIMESTAMP, TIMESTAMPTZ, BOOL, 2543, 2538, false, false),
    (2536, "=", TIMESTAMP, TIMESTAMPTZ, BOOL, 2542, 2539, true, false),
    (2537, ">=", TIMESTAMP, TIMESTAMPTZ, BOOL, 2541, 2534, false, false),
    (2538, ">", TIMESTAMP, TIMESTAMPTZ, BOOL, 2540, 2535, false, false),
    (2539, "<>", TIMESTAMP, TIMESTAMPTZ, BOOL, 2545, 2536, false, false),
    (2540, "<", TIMESTAMPTZ, TIMESTAMP, BOOL, 2538, 2543, false, false),
    (2541, "<=", TIMESTAMPTZ, TIMESTAMP, BOOL, 2537, 2544, false, false),
    (2542, "=", TIMESTAMPTZ, TIMESTAMP, BOOL, 2536, 2545, true, false),
    (2543, ">=", TIMESTAMPTZ, TIMESTAMP, BOOL, 2535, 2540, false, false),
    (2544, ">", TIMESTAMPTZ, TIMESTAMP, BOOL, 2534, 2541, false, false),
    (2545, "<>", TIMESTAMPTZ, TIMESTAMP, BOOL, 2539, 2542, false, false),
    (2551, "+", INTERVAL, DATE, TIMESTAMP, 1076, 0, false, false),
    (2553, "+", INTERVAL, TIMESTAMP, TIMESTAMP, 2066, 0, false, false),
    (2554, "+", INTERVAL, TIMESTAMPTZ, TIMESTAMPTZ, 1327, 0, false, false),
    (2555, "+", INT4, DATE, DATE, 1100, 0, false, false),
    (2750, "&&", ANYARRAY, ANYARRAY, BOOL, 2750, 0, false, false),
    (2751, "@>", ANYARRAY, ANYARRAY, BOOL, 2752, 0, false, false),
    (2752, "<@", ANYARRAY, ANYARRAY, BOOL, 2751, 0, false, false),
    (2779, "||", TEXT, ANYNONARRAY, TEXT, 0, 0, false, false),
    (2780, "||", ANYNONARRAY, TEXT, TEXT, 0, 0, false, false),
    (2972, "=", UUID, UUID, BOOL, 2972, 2973, true, true),
    (2973, "<>", UUID, UUID, BOOL, 2973, 2972, false, false),
    (2974, "<", UUID, UUID, BOOL, 2975, 2977, false, false),
    (2975, ">", UUID, UUID, BOOL, 2974, 2976, false, false),
    (2976, "<=", UUID, UUID, BOOL, 2977, 2975, false, false),
    (2977, ">=", UUID, UUID, BOOL, 2976, 2974, false, false),
    (3240, "=", JSONB, JSONB, BOOL, 3240, 3241, true, true),
    (3241, "<>", JSONB, JSONB, BOOL, 3241, 3240, false, false),
    (3242, "<", JSONB, JSONB, BOOL, 3243, 3245, false, false),
    (3243, ">", JSONB, JSONB, BOOL, 3242, 3244, false, false),
    (3244, "<=", JSONB, JSONB, BOOL, 3245, 3243, false, false),
    (3245, ">=", JSONB, JSONB, BOOL, 3244, 3242, false, false),
    (3284, "||", JSONB, JSONB, JSONB, 0, 0, false, false),
    (3285, "-", JSONB, TEXT, JSONB, 0, 0, false, false),
    (3286, "-", JSONB, INT4, JSONB, 0, 0, false, false),
    (2634, "~", NONE, INET, INET, 0, 0, false, false),
    (2635, "&", INET, INET, INET, 0, 0, false, false),
    (2636, "|", INET, INET, INET, 0, 0, false, false),
    (2637, "+", INET, INT8, INET, 2638, 0, false, false),
    (2638, "+", INT8, INET, INET, 2637, 0, false, false),
    (2639, "-", INET, INT8, INET, 0, 0, false, false),
    (2640, "-", INET, INET, INT8, 0, 0, false, false),
    (3362, "=", MACADDR8, MACADDR8, BOOL, 3362, 3363, true, true),
    (3363, "<>", MACADDR8, MACADDR8, BOOL, 3363, 3362, false, false),
    (3364, "<", MACADDR8, MACADDR8, BOOL, 3366, 3367, false, false),
    (3365, "<=", MACADDR8, MACADDR8, BOOL, 3367, 3366, false, false),
    (3366, ">", MACADDR8, MACADDR8, BOOL, 3364, 3365, false, false),
    (3367, ">=", MACADDR8, MACADDR8, BOOL, 3365, 3364, false, false),
    (3552, "&&", INET, INET, BOOL, 3552, 0, false, false),
    (3398, "-", JSONB, TEXT_ARRAY, JSONB, 0, 0, false, false),
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_operand_and_result_type_is_a_row_of_pg_type() {
        for row in OPERATORS {
            for oid in [row.left, row.right, row.result] {
                assert!(
                    oid == NONE || pg_type_category(oid).is_some(),
                    "operator {} names the type {oid}",
                    row.oid
                );
            }
        }
    }

    fn registered(name: &str) -> OperandType {
        OperandType::Registered(ast::Type {
            namespace: None,
            name: name.to_string(),
            size: None,
            array_dimensions: 0,
        })
    }

    fn engine(ty: EngineType) -> OperandType {
        OperandType::Engine {
            ty,
            array_dimensions: 0,
        }
    }

    fn chosen_id(op: &str, operands: &[OperandType]) -> Option<i64> {
        match choose_operator(op, operands).unwrap() {
            OperatorChoice::Chosen(chosen) => Some(chosen.id),
            OperatorChoice::LeftToTheEngine => None,
        }
    }

    #[test]
    fn a_literal_next_to_a_number_chooses_the_row_of_that_type() {
        let literal = || OperandType::StringLiteral("1".to_string());
        let integer = || engine(EngineType::Integer);
        assert_eq!(chosen_id("=", &[integer(), literal()]), Some(96));
        assert_eq!(chosen_id("<", &[literal(), integer()]), Some(97));
        assert_eq!(
            chosen_id("+", &[registered("smallint"), literal()]),
            Some(550)
        );
        assert_eq!(
            chosen_id("=", &[registered("numeric"), literal()]),
            Some(1752)
        );
        assert_eq!(
            chosen_id("=", &[engine(EngineType::Decimal), literal()]),
            Some(1752)
        );
        assert_eq!(chosen_id("=", &[integer(), integer()]), None);
    }

    fn list_choice(op: &str, operands: &[OperandType]) -> Option<OperatorChoice> {
        choose_list_operator(op, operands).unwrap()
    }

    #[test]
    fn an_in_list_gives_a_literal_the_common_type_of_its_values() {
        let literal = || OperandType::StringLiteral("1.5".to_string());
        let integer = || engine(EngineType::Integer);
        let decimal = || engine(EngineType::Decimal);
        let Some(OperatorChoice::Chosen(chosen)) =
            list_choice("=", &[integer(), literal(), decimal()])
        else {
            panic!("a row takes numeric and numeric");
        };
        assert_eq!(chosen.id, 1752);
        assert_eq!(chosen.operands.len(), 3);
        assert!(chosen.operands.iter().all(|ty| ty.name == "NUMERIC"));

        let two = || OperandType::StringLiteral("2".to_string());
        let Some(OperatorChoice::Chosen(chosen)) =
            list_choice("<>", &[integer(), two(), integer()])
        else {
            panic!("a row takes int4 and int4");
        };
        assert_eq!(chosen.id, 518);
    }

    #[test]
    fn an_in_list_compares_each_value_when_there_is_no_common_type_or_one_value() {
        let literal = || OperandType::StringLiteral("a".to_string());
        let integer = || engine(EngineType::Integer);
        let text = || engine(EngineType::Text);
        assert!(list_choice("=", &[integer(), literal()]).is_none());
        assert!(list_choice("=", &[text(), integer(), integer()]).is_none());
        let boolean_and_numeric = [
            registered("boolean"),
            literal(),
            engine(EngineType::Decimal),
        ];
        assert!(list_choice("=", &boolean_and_numeric).is_none());
    }

    #[test]
    fn a_double_keeps_the_numbers_up_to_fifteen_digits_and_the_ones_it_reads_back() {
        for kept in [
            "0.1",
            "1.50",
            "-123456789012345",
            "9007199254740992",
            "1e5",
            "100000000000000000000",
        ] {
            assert!(a_double_keeps(kept), "{kept}");
        }
        for lost in [
            "9007199254740993",
            "3.14159265358979323846",
            "1.5000000000000000001",
            "1.2345678901234567e5",
        ] {
            assert!(!a_double_keeps(lost), "{lost}");
        }
    }

    #[test]
    fn the_common_type_follows_the_implicit_casts() {
        assert_eq!(
            common_type(&[Some(INT4), None, Some(NUMERIC)]),
            Some(NUMERIC)
        );
        assert_eq!(common_type(&[Some(NUMERIC), Some(INT4)]), Some(NUMERIC));
        assert_eq!(
            common_type(&[Some(INT2), Some(INT8), Some(INT4)]),
            Some(INT8)
        );
        assert_eq!(
            common_type(&[Some(INT4), Some(FLOAT8), Some(NUMERIC)]),
            Some(FLOAT8)
        );
        assert_eq!(
            common_type(&[Some(DATE), Some(TIMESTAMPTZ)]),
            Some(TIMESTAMPTZ)
        );
        assert_eq!(common_type(&[Some(INT4), Some(TEXT)]), None);
        assert_eq!(common_type(&[None, None]), Some(TEXT));
    }

    #[test]
    fn core_decides_the_arithmetic_of_a_registered_numeric() {
        let integer = || engine(EngineType::Integer);
        for op in ["+", "*", "&"] {
            for operands in [
                [integer(), registered("numeric")],
                [registered("numeric"), engine(EngineType::Decimal)],
            ] {
                assert_eq!(chosen_id(op, &operands), None, "{op}");
            }
        }
    }

    #[test]
    fn a_date_is_added_and_subtracted_by_the_functions_of_its_rows() {
        let integer = || engine(EngineType::Integer);
        let function = |op: &str, operands: &[OperandType]| {
            let Ok(OperatorChoice::Chosen(chosen)) = choose_operator(op, operands) else {
                return None;
            };
            let function = chosen.function?;
            Some((chosen.id, function.name, function.result.name))
        };
        let expected =
            |id, name: &str, result: &str| Some((id, name.to_string(), result.to_string()));
        assert_eq!(
            function("+", &[registered("date"), integer()]),
            expected(1100, "date_pli", "date")
        );
        assert_eq!(
            function("+", &[integer(), registered("date")]),
            expected(2555, "integer_pl_date", "date")
        );
        assert_eq!(
            function("-", &[registered("date"), integer()]),
            expected(1101, "date_mii", "date")
        );
        assert_eq!(
            function("-", &[registered("date"), registered("date")]),
            expected(1099, "date_mi", "int4")
        );
        for refused in [
            ("*", [registered("date"), integer()]),
            ("+", [registered("date"), registered("date")]),
            ("-", [integer(), registered("date")]),
        ] {
            let error = choose_operator(refused.0, &refused.1).expect_err("no row takes these");
            assert!(error.to_string().contains("operator does not exist"));
        }
    }

    #[test]
    fn an_interval_is_computed_by_the_functions_of_its_rows() {
        let integer = || engine(EngineType::Integer);
        let function = |op: &str, operands: &[OperandType]| {
            let Ok(OperatorChoice::Chosen(chosen)) = choose_operator(op, operands) else {
                return None;
            };
            let function = chosen.function?;
            Some((chosen.id, function.name, function.result.name))
        };
        let expected =
            |id, name: &str, result: &str| Some((id, name.to_string(), result.to_string()));
        let interval = || registered("interval");
        assert_eq!(
            function("+", &[interval(), interval()]),
            expected(1337, "interval_pl", "interval")
        );
        assert_eq!(
            function("-", &[interval()]),
            expected(1336, "interval_um", "interval")
        );
        assert_eq!(
            function("*", &[interval(), integer()]),
            expected(1583, "interval_mul", "interval")
        );
        assert_eq!(
            function("*", &[registered("float8"), interval()]),
            expected(1584, "mul_d_interval", "interval")
        );
        assert_eq!(
            function("+", &[registered("timestamptz"), interval()]),
            expected(1327, "timestamptz_pl_interval", "timestamptz")
        );
        assert_eq!(
            function("+", &[interval(), registered("date")]),
            expected(2551, "interval_pl_date", "timestamp")
        );
        assert_eq!(
            function("-", &[registered("timestamp"), registered("timestamptz")]),
            expected(1328, "timestamptz_mi", "interval")
        );
        for refused in [
            ("*", [interval(), interval()]),
            ("+", [interval(), integer()]),
            ("-", [interval(), registered("date")]),
        ] {
            let error = choose_operator(refused.0, &refused.1).expect_err("no row takes these");
            assert!(error.to_string().contains("operator does not exist"));
        }
    }

    #[test]
    fn an_untyped_literal_next_to_a_time_type_is_resolved_as_postgres_resolves_it() {
        let literal = |text: &str| OperandType::StringLiteral(text.to_string());
        let choice = |op: &str, operands: &[OperandType]| {
            choose_operator(op, operands).map(|choice| match choice {
                OperatorChoice::Chosen(chosen) => Some((
                    chosen.id,
                    chosen
                        .operands
                        .iter()
                        .map(|operand| operand.name.clone())
                        .collect::<Vec<_>>(),
                    chosen.cast_operands,
                )),
                OperatorChoice::LeftToTheEngine => None,
            })
        };
        let names = |left: &str, right: &str| vec![left.to_string(), right.to_string()];
        assert_eq!(
            choice("+", &[registered("timestamp"), literal("1 day")]).unwrap(),
            Some((2066, names("timestamp", "interval"), vec![false, true]))
        );
        assert_eq!(
            choice("+", &[literal("1 day"), registered("timestamptz")]).unwrap(),
            Some((2554, names("interval", "timestamptz"), vec![true, false]))
        );
        assert_eq!(
            choice("-", &[registered("timestamp"), literal("2026-01-01")]).unwrap(),
            Some((2067, names("timestamp", "timestamp"), vec![false, true]))
        );
        assert_eq!(
            choice("*", &[registered("interval"), literal("2")]).unwrap(),
            Some((1583, names("interval", "float8"), vec![false, true]))
        );
        let error =
            choice("+", &[registered("date"), literal("1 day")]).expect_err("two rows take it");
        assert!(error
            .to_string()
            .contains("operator is not unique: date + unknown"));
    }

    #[test]
    fn a_time_casts_to_an_interval_where_no_row_takes_it() {
        let integer = || engine(EngineType::Integer);
        let time = || registered("time");
        let interval = || registered("interval");
        let chosen = |op: &str, operands: &[OperandType]| match choose_operator(op, operands) {
            Ok(OperatorChoice::Chosen(chosen)) => {
                let mut casts = chosen.cast_operands;
                casts.resize(chosen.operands.len(), false);
                (
                    chosen.id,
                    chosen.function.map(|function| function.name),
                    casts,
                )
            }
            _ => panic!("a row takes {op}"),
        };
        assert_eq!(
            chosen("+", &[time(), interval()]),
            (
                1800,
                Some("time_pl_interval".to_string()),
                vec![false, false]
            )
        );
        assert_eq!(
            chosen("-", &[time(), time()]),
            (1399, Some("time_mi_time".to_string()), vec![false, false])
        );
        assert_eq!(
            chosen("+", &[registered("date"), time()]),
            (1360, Some("datetime_pl".to_string()), vec![false, false])
        );
        assert_eq!(
            chosen("=", &[time(), interval()]),
            (1330, None, vec![true, false])
        );
        assert_eq!(
            chosen("*", &[time(), integer()]),
            (1583, Some("interval_mul".to_string()), vec![true, false])
        );
        assert_eq!(
            chosen("-", &[time()]),
            (1336, Some("interval_um".to_string()), vec![true])
        );
        assert_eq!(
            chosen("-", &[registered("date"), time()]),
            (
                1077,
                Some("date_mi_interval".to_string()),
                vec![false, true]
            )
        );
        let error = choose_operator("+", &[time(), time()]).expect_err("two rows take it");
        assert!(error
            .to_string()
            .contains("operator is not unique: time without time zone + time without time zone"));
        let error = choose_operator("+", &[time(), integer()]).expect_err("no row takes it");
        assert!(error.to_string().contains("operator does not exist"));
    }

    #[test]
    fn a_date_compares_with_a_timestamp_as_the_timestamp() {
        let cast = |op: &str, left: &str, right: &str| {
            let Ok(OperatorChoice::Chosen(chosen)) =
                choose_operator(op, &[registered(left), registered(right)])
            else {
                panic!("a row takes {left} and {right}");
            };
            let wanted: Vec<_> = chosen.operands.iter().map(|ty| ty.name.clone()).collect();
            (chosen.id, wanted, chosen.cast_operands)
        };
        let names = |name: &str| vec![name.to_string(), name.to_string()];
        assert_eq!(
            cast("=", "date", "timestamp"),
            (2347, names("timestamp"), vec![true, false])
        );
        assert_eq!(
            cast("<", "timestamptz", "date"),
            (2384, names("timestamptz"), vec![false, true])
        );
        assert_eq!(
            cast(">=", "timestamp", "timestamptz"),
            (2537, names("timestamptz"), vec![false, false])
        );
    }

    #[test]
    fn a_literal_next_to_a_date_is_read_as_a_date() {
        let literal = || OperandType::StringLiteral("2024-01-05".to_string());
        for ty in ["date", "timestamp", "timestamptz"] {
            let Ok(OperatorChoice::Chosen(chosen)) =
                choose_operator("<", &[literal(), registered(ty)])
            else {
                panic!("a row takes {ty}");
            };
            assert!(chosen.operands.iter().all(|operand| operand.name == ty));
            assert_eq!(chosen.cast_operands, [true, false]);
        }
    }

    #[test]
    fn the_rows_decide_what_core_does_not() {
        let integer = || engine(EngineType::Integer);
        let refused = |op: &str, operands: &[OperandType]| {
            let error = choose_operator(op, operands).expect_err("a refusal");
            error.to_string().contains("operator does not exist")
        };
        assert!(refused("<", &[registered("date"), integer()]));
        assert!(refused("=", &[registered("numeric"), registered("uuid")]));
        assert!(refused("+", &[integer(), registered("uuid")]));
        assert!(refused(
            "*",
            &[engine(EngineType::Decimal), registered("uuid")]
        ));
    }

    #[test]
    fn a_comparison_of_a_mac_address_reads_a_literal_as_its_type() {
        let literal = || OperandType::StringLiteral("08-00-2B-01-02-03".to_string());
        for (ty, ops) in [
            ("macaddr", [1220, 1221, 1222, 1223, 1224, 1225]),
            ("macaddr8", [3362, 3363, 3364, 3365, 3366, 3367]),
        ] {
            for (op, id) in ["=", "<>", "<", "<=", ">", ">="].into_iter().zip(ops) {
                assert_eq!(
                    chosen_id(op, &[registered(ty), literal()]),
                    Some(id),
                    "{op}"
                );
                assert_eq!(
                    chosen_id(op, &[literal(), registered(ty)]),
                    Some(id),
                    "{op}"
                );
                assert_eq!(chosen_id(op, &[registered(ty), registered(ty)]), Some(id));
            }
        }
        let list = [registered("macaddr"), literal(), literal()];
        let Some(OperatorChoice::Chosen(chosen)) = list_choice("=", &list) else {
            panic!("a row takes macaddr and macaddr");
        };
        assert_eq!(chosen.id, 1220);
        assert!(chosen.operands.iter().all(|ty| ty.name == "macaddr"));
    }

    #[test]
    fn a_mac_address_is_joined_to_text_through_its_output() {
        let literal = || OperandType::StringLiteral("x".to_string());
        let text = || engine(EngineType::Text);
        let Some(OperatorChoice::Chosen(chosen)) =
            Some(choose_operator("||", &[registered("macaddr"), literal()]).unwrap())
        else {
            panic!("a row takes the address and the text");
        };
        assert_eq!(chosen.id, 2780);
        assert_eq!(chosen.cast_operands, [true, false]);
        assert_eq!(
            chosen_id("||", &[text(), registered("macaddr8")]),
            Some(2779)
        );
        let refused = choose_operator("||", &[registered("macaddr"), registered("macaddr")]);
        assert!(refused.is_err());
        assert!(
            choose_operator("||", &[registered("macaddr"), engine(EngineType::Integer)]).is_err()
        );
    }

    #[test]
    fn a_mac_address_finds_no_operator_with_another_type_or_another_name() {
        let literal = || OperandType::StringLiteral("1".to_string());
        let refused = |op: &str, operands: &[OperandType]| {
            let error = choose_operator(op, operands).expect_err("a refusal");
            error.to_string().contains("operator does not exist")
        };
        let integer = || engine(EngineType::Integer);
        assert!(refused("=", &[registered("macaddr"), integer()]));
        assert!(refused(
            "=",
            &[registered("macaddr"), engine(EngineType::Text)]
        ));
        assert!(refused(
            "=",
            &[registered("macaddr"), registered("macaddr8")]
        ));
        assert!(refused("+", &[registered("macaddr"), literal()]));
        assert!(refused(
            "&",
            &[registered("macaddr8"), registered("macaddr8")]
        ));
    }

    #[test]
    fn a_comparison_of_an_inet_or_a_cidr_takes_the_rows_of_inet() {
        let literal = || OperandType::StringLiteral("10.0.0.1/8".to_string());
        for (op, id) in ["=", "<>", "<", "<=", ">", ">="]
            .into_iter()
            .zip([1201, 1202, 1203, 1204, 1205, 1206])
        {
            for ty in ["inet", "cidr"] {
                assert_eq!(chosen_id(op, &[registered(ty), literal()]), Some(id));
                assert_eq!(chosen_id(op, &[literal(), registered(ty)]), Some(id));
                assert_eq!(chosen_id(op, &[registered(ty), registered(ty)]), Some(id));
            }
            assert_eq!(
                chosen_id(op, &[registered("cidr"), registered("inet")]),
                Some(id)
            );
        }
        let Some(OperatorChoice::Chosen(chosen)) =
            Some(choose_operator("=", &[registered("cidr"), literal()]).unwrap())
        else {
            panic!("a row takes inet and inet");
        };
        assert!(chosen.operands.iter().all(|ty| ty.name == "inet"));
    }

    #[test]
    fn the_network_operators_run_the_functions_of_postgresql() {
        let inet = || registered("inet");
        let integer = || engine(EngineType::Integer);
        let function =
            |op: &str, operands: &[OperandType]| match choose_operator(op, operands).unwrap() {
                OperatorChoice::Chosen(chosen) => (
                    chosen.id,
                    chosen.function.map(|function| function.name),
                    chosen
                        .operands
                        .iter()
                        .map(|ty| ty.name.clone())
                        .collect::<Vec<_>>(),
                ),
                OperatorChoice::LeftToTheEngine => panic!("{op} is left to the engine"),
            };
        for (op, id, name) in [
            ("<<", 931, "network_sub"),
            ("<<=", 932, "network_subeq"),
            (">>", 933, "network_sup"),
            (">>=", 934, "network_supeq"),
            ("&", 2635, "inetand"),
            ("|", 2636, "inetor"),
            ("-", 2640, "inetmi"),
            ("&&", 3552, "network_overlap"),
        ] {
            assert_eq!(
                function(op, &[inet(), registered("cidr")]),
                (id, Some(name.to_string()), vec!["inet".to_string(); 2]),
                "{op}"
            );
        }
        assert_eq!(
            function("+", &[inet(), integer()]),
            (
                2637,
                Some("inetpl".to_string()),
                vec!["inet".to_string(), "bigint".to_string()]
            )
        );
        assert_eq!(
            function("+", &[integer(), inet()]).1.as_deref(),
            Some("int8pl_inet")
        );
        assert_eq!(
            function("-", &[inet(), integer()]).1.as_deref(),
            Some("inetmi_int8")
        );
        assert_eq!(function("~", &[inet()]).1.as_deref(), Some("inetnot"));
    }

    #[test]
    fn a_parameter_next_to_an_inet_is_read_as_the_type_of_its_slot() {
        let cast_operands =
            |op: &str, operands: &[OperandType]| match choose_operator(op, operands).unwrap() {
                OperatorChoice::Chosen(chosen) => chosen.cast_operands,
                OperatorChoice::LeftToTheEngine => panic!("{op} is left to the engine"),
            };
        let inet = || registered("inet");
        let parameter = || OperandType::Untyped;
        assert_eq!(cast_operands("<<", &[inet(), parameter()]), [false, true]);
        assert_eq!(cast_operands("&", &[parameter(), inet()]), [true, false]);
        assert_eq!(cast_operands("+", &[inet(), parameter()]), [false, true]);
        assert_eq!(cast_operands("=", &[inet(), parameter()]), [false, true]);
    }

    #[test]
    fn an_overlap_of_arrays_is_left_to_the_engine() {
        let array = OperandType::Engine {
            ty: EngineType::Text,
            array_dimensions: 1,
        };
        assert_eq!(
            chosen_id("&&", &[array.clone(), array]),
            None,
            "arrays are not checked"
        );
    }

    #[test]
    fn an_in_list_of_a_cidr_reads_its_literals_as_inet() {
        let literal = || OperandType::StringLiteral("10.0.0.1/8".to_string());
        let list = [registered("cidr"), literal(), literal()];
        let Some(OperatorChoice::Chosen(chosen)) = list_choice("=", &list) else {
            panic!("a row takes inet and inet");
        };
        assert_eq!(chosen.id, 1201);
        assert!(chosen.operands.iter().all(|ty| ty.name == "inet"));
    }

    #[test]
    fn an_inet_is_joined_to_text_through_its_text_form() {
        let literal = || OperandType::StringLiteral("x".to_string());
        for ty in ["inet", "cidr"] {
            let Some(OperatorChoice::Chosen(chosen)) =
                Some(choose_operator("||", &[registered(ty), literal()]).unwrap())
            else {
                panic!("a row takes the address and the text");
            };
            assert_eq!(chosen.id, 2780);
            assert_eq!(chosen.cast_operands, [true, false]);
            assert!(choose_operator("||", &[registered(ty), registered(ty)]).is_err());
        }
    }

    #[test]
    fn an_inet_finds_no_operator_with_another_type_or_another_name() {
        let literal = || OperandType::StringLiteral("1".to_string());
        let refused = |op: &str, operands: &[OperandType]| {
            let error = choose_operator(op, operands).expect_err("a refusal");
            error.to_string().contains("operator does not exist")
        };
        assert!(refused(
            "=",
            &[registered("inet"), engine(EngineType::Integer)]
        ));
        assert!(refused(
            "=",
            &[registered("inet"), engine(EngineType::Text)]
        ));
        assert!(refused("=", &[registered("inet"), registered("macaddr")]));
        assert!(refused("+", &[registered("inet"), registered("inet")]));
        assert!(refused("*", &[registered("inet"), literal()]));
        assert!(refused(
            "<<",
            &[registered("inet"), engine(EngineType::Integer)]
        ));
    }

    #[test]
    fn every_commutator_and_negator_is_a_row() {
        for row in OPERATORS {
            for oid in [row.commutator, row.negator] {
                assert!(
                    oid == NONE || OPERATORS.iter().any(|other| other.oid == oid),
                    "operator {} names the operator {oid}",
                    row.oid
                );
            }
        }
    }

    #[test]
    fn checked_types_are_the_types_of_the_rows() {
        let in_rows = |oid: i64| {
            OPERATORS
                .iter()
                .any(|row| row.left == oid || row.right == oid)
        };
        for row in OPERATORS {
            for oid in [row.left, row.right] {
                assert!(
                    oid == NONE || CHECKED_TYPES.contains(&oid),
                    "row {} takes a type that CHECKED_TYPES does not name",
                    row.oid
                );
            }
        }
        for oid in CHECKED_TYPES {
            // PostgreSQL has no operator rows for regclass, varchar and
            // bpchar: they take the operators of the type that they cast to
            // implicitly, oid and text. Cidr takes those of inet. Json has no row because PostgreSQL
            // has no comparison of json.
            let casts_to_a_type_with_rows = CHECKED_TYPES
                .iter()
                .any(|other| in_rows(*other) && implicitly_casts(oid, *other));
            assert!(
                oid == JSON || casts_to_a_type_with_rows,
                "no row takes type {oid}, which CHECKED_TYPES names"
            );
        }
    }
}
