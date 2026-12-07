use turso_pg_typing::{
    type_of, Answer, BuiltinCatalog, Column, Error, Relation, TranslatedTypeNames, TypeFunctions,
};

struct Names;

impl TypeFunctions for Names {
    fn format_type(&self, type_id: i64, _typmod: Option<i32>) -> Option<String> {
        match type_id {
            23 => Some("integer".to_string()),
            25 => Some("text".to_string()),
            _ => None,
        }
    }
}

fn relation(name: &str, alias: Option<&str>, columns: &[(&str, i64)]) -> Relation {
    Relation {
        name: name.to_string(),
        type_id: 0,
        array_type_id: 0,
        primary_key: Vec::new(),
        alias: alias.map(str::to_string),
        columns: columns
            .iter()
            .map(|(name, type_id)| Column {
                name: name.to_string(),
                type_id: *type_id,
                typmod: -1,
                collation: 0,
            })
            .collect(),
    }
}

fn answer(expression: &str, relations: Vec<Relation>) -> Answer<String> {
    let catalog = BuiltinCatalog::get();
    type_of(
        expression,
        relations,
        &[],
        catalog,
        &TranslatedTypeNames::new(catalog),
        &Names,
    )
}

fn error(sqlstate: &'static str, message: &str) -> Answer<String> {
    Answer::Error(Error::Failed {
        sqlstate,
        message: message.to_string(),
        hint: None,
        detail: None,
    })
}

#[test]
fn a_column_has_the_type_of_the_relation() {
    let relations = vec![relation("t", None, &[("a", 23), ("b", 25)])];
    assert_eq!(
        answer("a", relations.clone()),
        Answer::Value("integer".into())
    );
    assert_eq!(answer("(b)", relations), Answer::Value("text".into()));
}

#[test]
fn a_qualified_column_uses_the_alias() {
    let relations = vec![
        relation("t", Some("x"), &[("a", 23)]),
        relation("u", None, &[("a", 25)]),
    ];
    assert_eq!(
        answer("x.a", relations.clone()),
        Answer::Value("integer".into())
    );
    assert_eq!(answer("u.a", relations), Answer::Value("text".into()));
}

#[test]
fn a_name_that_binds_to_nothing_or_to_two_columns_is_an_error() {
    let relations = vec![
        relation("t", None, &[("a", 23)]),
        relation("u", None, &[("a", 25)]),
    ];
    assert_eq!(
        answer("z", relations.clone()),
        error("42703", "column \"z\" does not exist")
    );
    assert_eq!(
        answer("a", relations),
        error("42702", "column reference \"a\" is ambiguous")
    );
}
