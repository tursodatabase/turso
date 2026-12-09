//! The functions that let a foreign key compare a bpchar (`char(n)`) child key
//! with a text or varchar parent key. PostgreSQL compares them as text: it
//! casts the child key to text, which removes the spaces at the end, and
//! compares the two texts. A bpchar stores its spaces, so the engine converts
//! a key value to the form of the other column before it looks for the rows
//! of that column.

use std::sync::{Arc, LazyLock};
use turso_core::dialect::{ForeignKeyConversion, ScalarFuncContext};
use turso_core::native_ext::{FunctionArity, ScalarCall, ScalarFunction};
use turso_core::types::IOResultOr;
use turso_core::{ExternalFunc, Func, IOResult, LimboError, Register, Value};

/// The conversion of a foreign key whose child key column has the type
/// `child` and whose parent key column has the type `parent`, or None when
/// the comparison of the parent column already finds the rows on both sides.
/// That is so for a text or varchar child key with a bpchar parent key: the
/// parent column compares as a bpchar, which ignores the spaces at the end.
///
/// FIXME(pg-catalog): This hand-codes how ATAddForeignKeyConstraint compares a bpchar child key with a text or varchar parent key. The default btree operator class of text is `text_ops`, and varchar uses it too, because varchar has no operator class with varchar as its input type. The operator family `text_ops` has no operator for bpchar, so PostgreSQL casts the child key to text with the implicit cast of pg_cast (`text(bpchar)`, which is `rtrim1`) and compares with `texteq`. The engine compares only values of one type when it searches an index, so it converts the key first. An expression tree that carries PostgreSQL types, with the casts of pg_cast in the key comparison, replaces this.
pub(crate) fn foreign_key_conversion(child: &str, parent: &str) -> Option<ForeignKeyConversion> {
    match (child, parent) {
        ("bpchar", "text" | "varchar") => {
            let [to_text, to_bpchar] = &*CONVERSION_FUNCTIONS;
            Some(ForeignKeyConversion {
                to_parent: to_text.clone(),
                to_child: to_bpchar.clone(),
            })
        }
        _ => None,
    }
}

/// The functions of [KeyConversion::BpCharToText] and
/// [KeyConversion::TextToBpChar]. They are not registered by name, so SQL
/// cannot call them.
static CONVERSION_FUNCTIONS: LazyLock<[Func; 2]> = LazyLock::new(|| {
    [KeyConversion::BpCharToText, KeyConversion::TextToBpChar].map(|conversion| {
        let function = ExternalFunc::new_native_scalar(
            conversion.name().to_string(),
            FunctionArity::Exact(1),
            true,
            conversion,
        )
        .expect("a key conversion takes one argument");
        Func::External(Arc::new(function))
    })
});

/// A conversion of a stored key value between a bpchar and a text.
#[derive(Debug, Clone, Copy)]
enum KeyConversion {
    BpCharToText,
    TextToBpChar,
}

impl ScalarFunction for KeyConversion {
    type Call = Self;

    fn create_call(&self) -> turso_core::Result<Self::Call> {
        Ok(*self)
    }
}

impl ScalarCall for KeyConversion {
    type Output = Option<String>;

    fn step(
        &mut self,
        _context: &ScalarFuncContext<'_>,
        args: &[Register],
    ) -> IOResultOr<Option<String>> {
        match args.first().map(Register::get_value) {
            Some(Value::Text(stored)) => Ok(IOResult::Done(self.run(stored.as_str()))),
            Some(Value::Null) => Ok(IOResult::Done(None)),
            other => Err(Box::new(LimboError::InternalError(format!(
                "{} got {other:?}, which is not a stored key",
                self.name()
            )))),
        }
    }
}

impl KeyConversion {
    /// The name that EXPLAIN shows.
    fn name(self) -> &'static str {
        match self {
            Self::BpCharToText => "foreign_key_bpchar_to_text",
            Self::TextToBpChar => "foreign_key_text_to_bpchar",
        }
    }

    /// The value of the other type that is equal to `stored`, or None when no
    /// value of the other type is equal to it.
    fn run(self, stored: &str) -> Option<String> {
        match self {
            // The cast from bpchar to text (`rtrim1`) removes only spaces.
            Self::BpCharToText => Some(stored.trim_end_matches(' ').to_string()),
            // A bpchar cast to text has no space at the end, so a text with
            // one is equal to no bpchar. Any other text is equal to each
            // bpchar that is the same text with spaces added at the end. The
            // child key compares as a bpchar, which ignores those spaces, so
            // the text finds all of them.
            Self::TextToBpChar if stored.ends_with(' ') => None,
            Self::TextToBpChar => Some(stored.to_string()),
        }
    }
}
