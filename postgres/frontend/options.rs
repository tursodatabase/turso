use crate::error::sqlstate_error;
use turso_core::{array_values_from_any, LimboError, Result, Value};
use turso_pg_parser::sqlstate::SQLSTATE_NULL_VALUE_NOT_ALLOWED;

pub(crate) fn append_options(input: &Value, rows: &mut Vec<Vec<Value>>) -> Result<()> {
    let values = array_values_from_any(input).ok_or_else(|| {
        LimboError::InvalidArgument("pg_options_to_table requires a text array".into())
    })?;
    for value in values {
        if matches!(value, Value::Blob(_)) {
            append_options(&value, rows)?;
            continue;
        }
        if matches!(value, Value::Null) {
            return Err(sqlstate_error(
                SQLSTATE_NULL_VALUE_NOT_ALLOWED,
                "null array element not allowed in this context",
                None,
            ));
        }
        let option = value.to_string();
        let (name, value) = match option.split_once('=') {
            Some((name, value)) => (name, Value::build_text(value.to_owned())),
            None => (option.as_str(), Value::Null),
        };
        rows.push(vec![Value::build_text(name.to_owned()), value]);
    }
    Ok(())
}
