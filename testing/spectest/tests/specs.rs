//! Tests of the tool. The `spectest` program checks the spec files.

use spectest::Frontend;

/// A property that is not true must fail on each frontend, with the case
/// that shows it.
#[test]
fn wrong_property_does_not_hold() {
    let spec = "
        prop wrong(t: relation, p: predicate(t)) {
            SELECT * FROM t WHERE NOT p
            ==
            t | where p
        }
    ";
    for frontend in [Frontend::Postgres, Frontend::Sqlite] {
        let mut calls = 0;
        let outcomes = spectest::check(spec, frontend, 200, 0, &mut |_, _, _| calls += 1).unwrap();
        assert_eq!(calls, 200);
        assert_eq!(outcomes.len(), 1);
        assert_eq!(outcomes[0].name, "wrong");
        assert!(outcomes[0].failures > 0);
        let report = outcomes[0].smallest_failure.as_ref().unwrap();
        assert!(
            report.starts_with("prop wrong does not hold for case "),
            "{report}"
        );
        assert!(report.contains("SELECT * FROM t WHERE NOT ("), "{report}");
    }
}

/// The definitions of the joins hold on each frontend.
#[test]
fn joins_hold() {
    let spec = "
        prop left_join(a, b: relation, p: predicate(a, b)) {
            SELECT * FROM a LEFT JOIN b ON p
            ==
            (a * b | where p) + (a | antijoin b on p) * nulls(b)
        }
        prop right_join(a, b: relation, p: predicate(a, b)) {
            SELECT * FROM a RIGHT JOIN b ON p
            ==
            let matches = a * b | where p
            matches + nulls(a) * (b | antijoin a on p)
        }
    ";
    for frontend in [Frontend::Postgres, Frontend::Sqlite] {
        let outcomes = spectest::check(spec, frontend, 50, 0, &mut |_, _, _| {}).unwrap();
        assert_eq!(outcomes.len(), 2);
        for outcome in outcomes {
            assert_eq!(outcome.failures, 0, "{:?}", outcome.smallest_failure);
        }
    }
}

#[test]
fn spec_errors_have_the_line_of_the_property() {
    let spec = "
        # The predicate is over a relation that is not a parameter.
        prop unknown(t: relation, p: predicate(u)) {
            SELECT * FROM t WHERE p
            ==
            t | where p
        }
    ";
    let error = spectest::check(spec, Frontend::Sqlite, 200, 0, &mut |_, _, _| {})
        .err()
        .unwrap();
    assert_eq!(format!("{error:#}"), "line 3: `u` is not a relation");
}

#[test]
fn algebra_errors_say_what_is_wrong() {
    let spec = "
        prop mixed(a, b: relation, p: predicate(a, b)) {
            SELECT * FROM a JOIN b ON p
            ==
            a * b + a | where p
        }
    ";
    let error = spectest::check(spec, Frontend::Sqlite, 200, 0, &mut |_, _, _| {})
        .err()
        .unwrap();
    assert_eq!(
        format!("{error:#}"),
        "line 2: the two sides of `+` have different columns"
    );
}
