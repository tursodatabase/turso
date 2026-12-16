//! Chooses the function of a call from the types of its arguments, with the
//! rules of PostgreSQL 18.

pub(crate) mod candidates;
pub mod catalog;
pub(crate) mod coerce;
pub(crate) mod error;
pub(crate) mod function;
pub(crate) mod generic;

pub use candidates::FunctionName;
use catalog::ANYOID;
pub use catalog::{
    get_element_type, CastMethod, CastRow, Catalog, ProcRow, TypeKind, TypeRow, ANYARRAYOID,
    ANYENUMOID, INVALID_OID,
};
pub use coerce::{can_coerce_type, is_preferred_type, type_category};
pub use error::ResolveError;
pub use function::CallResult;

/// The type of one argument of a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArgType {
    Known(i64),
    /// An untyped literal or parameter.
    Unknown,
}

/// What PostgreSQL does to an argument to make it the type of its parameter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArgCoercion {
    Array,
    None,
    Relabel,
    /// Calls the cast function with this oid.
    Function(i64),
    ViaInputOutput,
    /// Reads the untyped literal or parameter as the type of the parameter.
    Literal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedCall {
    /// The oid of the chosen `pg_proc` row.
    pub oid: i64,
    pub parameter_types: Vec<i64>,
    pub coercions: Vec<ArgCoercion>,
    pub result_type: i64,
    /// The arguments that the variadic parameter of the row takes, none for a
    /// row that is not variadic.
    pub variadic: Option<Variadic>,
}

/// The trailing arguments of a call that a variadic parameter takes. The
/// parameter appears in `parameter_types` and `coercions` once for each of
/// them, as its element type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Variadic {
    pub count: usize,
    pub element_type: i64,
}

impl Variadic {
    /// Whether the call passes the arguments as one array, which is every
    /// variadic parameter but `VARIADIC "any"`.
    pub fn is_packed_into_array(&self) -> bool {
        self.element_type != ANYOID
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resolution {
    Resolved(ResolvedCall),
    Unsupported(Reason),
    Error(ResolveError),
}

/// Why a call cannot be resolved here and is left to the engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    /// A parameter or the result is of a polymorphic type, such as `anyelement`.
    Polymorphic,
    Composite,
    Array,
    /// The call is a cast written as a function call, such as `text(x)`.
    Cast,
    Aggregate,
    Window,
    Procedure,
    /// A parameter or the result of the chosen function is of type `internal`.
    Internal,
    TooManyArguments,
    /// The catalog has no `pg_type` row for a type of the call.
    MissingType,
    /// A concrete polymorphic element has no corresponding array.
    MissingArrayType,
}

/// What the result type of the call is: the type of the row that PostgreSQL
/// picks, or the argument that decides it.
pub fn resolve_call_result(
    catalog: &dyn Catalog,
    name: FunctionName<'_>,
    arguments: &[ArgType],
) -> Option<CallResult> {
    function::call_result(catalog, name, arguments)
}

/// Chooses the function that PostgreSQL runs for `name(arguments)`.
pub fn resolve_function(
    catalog: &dyn Catalog,
    name: FunctionName<'_>,
    arguments: &[ArgType],
) -> Resolution {
    match function::parse_func_or_column(catalog, name, arguments) {
        Ok(Ok(call)) => Resolution::Resolved(call),
        Ok(Err(error)) => Resolution::Error(error),
        Err(reason) => Resolution::Unsupported(reason),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Builtins, Coercion};

    #[test]
    fn abs_of_a_domain_uses_the_integer_overload() {
        let domain = Builtins.pg_type_oid("cardinal_number").unwrap();
        let int4 = Builtins.pg_type_oid("int4").unwrap();
        let call = resolve_function(
            &Builtins,
            FunctionName::built_in("abs"),
            &[ArgType::Known(domain)],
        );
        let Resolution::Resolved(call) = call else {
            panic!("{call:?}")
        };
        assert_eq!(call.parameter_types, [int4]);
        assert_eq!(call.coercions, [ArgCoercion::Relabel]);
        assert_eq!(call.result_type, int4);
    }

    #[test]
    fn array_coercion_follows_the_direction_of_the_element_cast() {
        let integers = Builtins.pg_type_oid("_int4").unwrap();
        let bigints = Builtins.pg_type_oid("_int8").unwrap();
        assert_eq!(
            can_coerce_type(&Builtins, &[integers], &[bigints], Coercion::Implicit),
            Ok(true)
        );
        assert_eq!(
            can_coerce_type(&Builtins, &[bigints], &[integers], Coercion::Implicit),
            Ok(false)
        );
    }

    #[test]
    fn a_row_matches_record_but_not_an_unrelated_row_type() {
        let class = Builtins.pg_type_oid("pg_class").unwrap();
        let other = Builtins.pg_type_oid("pg_type").unwrap();
        assert_eq!(
            can_coerce_type(
                &Builtins,
                &[class],
                &[catalog::RECORDOID],
                Coercion::Implicit
            ),
            Ok(true)
        );
        assert_eq!(
            can_coerce_type(&Builtins, &[class], &[other], Coercion::Implicit),
            Ok(false)
        );
    }

    #[test]
    fn compatible_arrays_can_widen_their_elements_but_exact_arrays_cannot() {
        let actual = [
            Builtins.pg_type_oid("_int4").unwrap(),
            Builtins.pg_type_oid("int8").unwrap(),
        ];
        let matches =
            |types: &[i64]| can_coerce_type(&Builtins, &actual, types, Coercion::Implicit);
        assert_eq!(
            matches(&[catalog::ANYCOMPATIBLEARRAYOID, catalog::ANYCOMPATIBLEOID]),
            Ok(true)
        );
        assert_eq!(
            matches(&[catalog::ANYARRAYOID, catalog::ANYELEMENTOID]),
            Ok(false)
        );
    }

    #[test]
    fn jsonb_set_can_omit_create_if_missing_but_not_replacement() {
        let name = FunctionName::built_in("jsonb_set");
        let rows = candidates::funcname_get_candidates(&Builtins, name, 3, &[], false).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].args, [3802, 1009, 3802]);
        assert!(
            candidates::funcname_get_candidates(&Builtins, name, 2, &[], false)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn an_unknown_parameter_does_not_get_the_literal_cast_shortcut() {
        use function::{choose_candidate, FuncDetailCode};
        let name = FunctionName::built_in("int4");
        let target = Builtins.pg_type_oid("int4");
        let choose = |literal| {
            choose_candidate(
                &Builtins,
                name,
                &[catalog::UNKNOWNOID],
                vec![],
                target,
                literal,
            )
            .unwrap()
            .code
        };
        assert_eq!(choose(true), FuncDetailCode::Coercion);
        assert_eq!(choose(false), FuncDetailCode::NotFound);
    }

    #[test]
    fn explicit_variadic_keeps_the_path_array_intact() {
        let name = FunctionName::built_in("jsonb_extract_path");
        let rows = candidates::funcname_get_candidates(&Builtins, name, 2, &[], true).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].args, [3802, 1009]);
        assert_eq!(rows[0].nvargs, 0);
    }

    #[test]
    fn argument_names_require_a_valid_oid() {
        let oid = Builtins.pg_proc("jsonb_set")[0].oid;
        assert!(!Builtins.argument_names(oid).is_empty());
        assert!(Builtins.argument_names(oid + (1_i64 << 32)).is_empty());
    }

    #[test]
    fn named_arguments_match_in_call_order() {
        let name = FunctionName::built_in("jsonb_set");
        let named = ["replacement".into(), "path".into()];
        let rows = candidates::funcname_get_candidates(&Builtins, name, 3, &named, false).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].args, [3802, 3802, 1009]);
    }
}
