//! Chooses the function of a call from the types of its arguments, with the
//! rules of PostgreSQL 18. The rules are in `turso_pg_typing::resolve`; this
//! module gives them the catalog of the frontend.

mod pg_catalog;

pub(crate) use pg_catalog::PgCatalog;
pub(crate) use turso_pg_typing::resolve::*;

#[cfg(test)]
mod tests {
    use super::*;

    const INT4: i64 = 23;
    const TEXT: i64 = 25;
    const DATE: i64 = 1082;
    const TIME: i64 = 1083;
    const TIMESTAMP: i64 = 1114;
    const TIMESTAMPTZ: i64 = 1184;
    const INTERVAL: i64 = 1186;
    const JSONB: i64 = 3802;
    const UUID: i64 = 2950;

    fn resolve(name: &str, arguments: &[ArgType]) -> Resolution {
        resolve_function(&PgCatalog, FunctionName::built_in(name), arguments)
    }

    fn proname(oid: i64) -> &'static str {
        turso_pg_catalog::PgProc::by_oid(u32::try_from(oid).unwrap())
            .unwrap()
            .prosrc
    }

    fn resolved(name: &str, arguments: &[ArgType]) -> ResolvedCall {
        match resolve(name, arguments) {
            Resolution::Resolved(call) => call,
            other => panic!("{name} is not resolved: {other:?}"),
        }
    }

    #[test]
    fn the_result_type_of_a_call_is_the_prorettype_of_its_row() {
        let result = |name: &str, args: &[ArgType]| match resolve_call_result(
            &PgCatalog,
            FunctionName::built_in(name),
            args,
        ) {
            Some(CallResult::Type(oid)) => Some(oid),
            _ => None,
        };
        let (int8, numeric, float8) = (20, 1700, 701);
        assert_eq!(result("count", &[]), Some(int8));
        assert_eq!(result("count", &[ArgType::Known(INT4)]), Some(int8));
        assert_eq!(result("row_number", &[]), Some(int8));
        assert_eq!(result("percent_rank", &[]), Some(float8));
        assert_eq!(result("sum", &[ArgType::Known(INT4)]), Some(int8));
        assert_eq!(result("sum", &[ArgType::Known(int8)]), Some(numeric));
        assert_eq!(
            result("mod", &[ArgType::Known(INT4), ArgType::Known(INT4)]),
            Some(INT4)
        );
        assert_eq!(result("sqrt", &[ArgType::Known(float8)]), Some(float8));
        assert_eq!(result("a_function_that_does_not_exist", &[]), None);
    }

    #[test]
    fn a_function_takes_the_row_of_its_argument_type() {
        for (ty, source) in [
            (DATE, "date_finite"),
            (TIMESTAMP, "timestamp_finite"),
            (TIMESTAMPTZ, "timestamp_finite"),
            (INTERVAL, "interval_finite"),
        ] {
            let call = resolved("isfinite", &[ArgType::Known(ty)]);
            assert_eq!(proname(call.oid), source);
            assert_eq!(call.coercions, vec![ArgCoercion::None]);
        }
    }

    #[test]
    fn an_implicit_cast_reaches_the_row_that_takes_the_target_type() {
        let call = resolved("isfinite", &[ArgType::Known(TIME)]);
        assert_eq!(proname(call.oid), "interval_finite");
        assert_eq!(call.parameter_types, vec![INTERVAL]);
        assert!(matches!(call.coercions[0], ArgCoercion::Function(_)));
    }

    #[test]
    fn an_argument_with_no_implicit_cast_finds_no_function() {
        for ty in [TEXT, INT4] {
            let Resolution::Error(error) = resolve("isfinite", &[ArgType::Known(ty)]) else {
                panic!("isfinite of {ty} is not an error");
            };
            assert_eq!(error.sqlstate(), "42883");
        }
    }

    #[test]
    fn a_range_parameter_takes_no_argument_that_is_not_a_range() {
        let Resolution::Error(error) = resolve("upper", &[ArgType::Known(TIMESTAMPTZ)]) else {
            panic!("upper of a timestamptz is not an error");
        };
        assert_eq!(error.sqlstate(), "42883");
    }

    #[test]
    fn an_untyped_argument_is_ambiguous_between_the_rows() {
        let Resolution::Error(error) = resolve("isfinite", &[ArgType::Unknown]) else {
            panic!("isfinite of an unknown literal is not an error");
        };
        assert_eq!(error.sqlstate(), "42725");
    }

    #[test]
    fn an_untyped_argument_takes_the_type_of_the_only_row_that_fits() {
        let call = resolved("date_trunc", &[ArgType::Unknown, ArgType::Known(INTERVAL)]);
        assert_eq!(call.parameter_types, vec![TEXT, INTERVAL]);
        assert_eq!(call.coercions[0], ArgCoercion::Literal);
    }

    #[test]
    fn a_name_with_no_row_finds_no_function() {
        let Resolution::Error(error) = resolve("no_such_function", &[ArgType::Known(INT4)]) else {
            panic!("a function that does not exist is not an error");
        };
        assert_eq!(error.sqlstate(), "42883");
    }

    #[test]
    fn the_result_of_an_aggregate_over_anyelement_is_the_type_of_its_argument() {
        const FLOAT8: i64 = 701;
        let result = |name: &str, args: &[ArgType]| {
            resolve_call_result(&PgCatalog, FunctionName::built_in(name), args)
        };
        for argument in [DATE, TIMESTAMP, TIMESTAMPTZ, INTERVAL, INT4] {
            assert_eq!(
                result(
                    "percentile_disc",
                    &[ArgType::Known(FLOAT8), ArgType::Known(argument)]
                ),
                Some(CallResult::Argument(1))
            );
        }
        assert_eq!(
            result(
                "percentile_disc",
                &[ArgType::Known(FLOAT8), ArgType::Unknown]
            ),
            None
        );
        assert_eq!(
            result("abs", &[ArgType::Known(INT4)]),
            Some(CallResult::Type(INT4))
        );
    }

    #[test]
    fn a_row_with_an_anyelement_parameter_is_chosen_by_the_type_of_the_argument() {
        const FLOAT8: i64 = 701;
        for argument in [DATE, TIMESTAMPTZ, INTERVAL] {
            assert!(matches!(
                resolve(
                    "percentile_disc",
                    &[ArgType::Known(FLOAT8), ArgType::Known(argument)]
                ),
                Resolution::Unsupported(Reason::Aggregate)
            ));
        }
    }

    #[test]
    fn a_variadic_any_parameter_takes_each_trailing_argument() {
        const ANY: i64 = 2276;
        let call = resolved(
            "num_nonnulls",
            &[ArgType::Known(INT4), ArgType::Known(TEXT), ArgType::Unknown],
        );
        assert_eq!(call.parameter_types, vec![ANY, ANY, ANY]);
        let variadic = call.variadic.unwrap();
        assert_eq!(variadic.count, 3);
        assert!(!variadic.is_packed_into_array());
    }

    #[test]
    fn a_variadic_array_parameter_takes_each_trailing_argument_as_its_element() {
        let call = resolved(
            "jsonb_extract_path",
            &[
                ArgType::Known(JSONB),
                ArgType::Known(TEXT),
                ArgType::Known(TEXT),
            ],
        );
        assert_eq!(call.parameter_types, vec![JSONB, TEXT, TEXT]);
        let variadic = call.variadic.unwrap();
        assert_eq!((variadic.count, variadic.element_type), (2, TEXT));
        assert!(variadic.is_packed_into_array());
    }

    #[test]
    fn the_fixed_parameters_of_a_variadic_row_are_checked() {
        for (name, first) in [("concat_ws", UUID), ("format", JSONB)] {
            let Resolution::Error(error) =
                resolve(name, &[ArgType::Known(first), ArgType::Known(INT4)])
            else {
                panic!("{name} of {first} is not an error");
            };
            assert_eq!(error.sqlstate(), "42883");
        }
    }

    #[test]
    fn a_row_that_is_not_variadic_wins_over_a_variadic_row_of_the_same_arguments() {
        let call = resolved(
            "jsonb_delete",
            &[ArgType::Known(JSONB), ArgType::Known(TEXT)],
        );
        assert_eq!(call.variadic, None);
        assert_eq!(call.parameter_types, vec![JSONB, TEXT]);
    }

    #[test]
    fn the_variadic_parameter_of_concat_ws_takes_one_argument() {
        let call = resolved("concat_ws", &[ArgType::Unknown, ArgType::Known(INT4)]);
        assert_eq!(call.variadic.unwrap().count, 1);
    }

    #[test]
    fn a_polymorphic_function_is_left_to_the_engine() {
        const ANYARRAY: i64 = 2277;
        assert!(matches!(
            resolve(
                "array_append",
                &[ArgType::Known(ANYARRAY), ArgType::Known(INT4)]
            ),
            Resolution::Unsupported(Reason::Polymorphic)
        ));
    }
}
