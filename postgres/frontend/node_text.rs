//! The text of a stored expression: what a catalog column of the type
//! `pg_node_tree` holds.
//!
//! The text is a form of tursopg, as the text of `pg_node_tree` is a form
//! of PostgreSQL. Only [`to_text`] writes it and only [`from_text`] reads
//! it. It has the nodes of the typed tree in the order of their fields:
//!
//! - A number is in decimal. A floating point number is its bits.
//! - `t` and `f` are the booleans. `~` is no value, and `?` comes before a
//!   value that can be absent.
//! - A text is its length in bytes, `:` and its bytes: `5:lower`.
//! - A list is `[`, its length, its elements and `]`.
//! - A node with fields is `(`, the fields in their order and `)`.
//! - A node that is one of several kinds is `<`, the name of the kind, its
//!   fields and `>`: `<Column ~ 0 2 f>`.
//!
//! A space is between two parts.
//!
//! The writer and the reader call themselves for each level of the tree,
//! and a level takes several KiB of stack in a debug build. So the text has
//! a limit on its depth, [`MAX_DEPTH`], which both of them check. A
//! statement that makes a deeper expression fails, and the catalog never
//! holds a text that the reader refuses. A text with more than
//! [`INLINE_DEPTH`] levels is written and read on a thread with a stack of
//! [`DEEP_STACK_BYTES`], so the stack of the caller does not decide what
//! the catalog can hold.
//!
//! A chain of AND or of OR is the exception. The tree has one level for
//! each term of the chain, and a statement can have thousands of terms.
//! So the text has the chain as one node with the list of its terms, as
//! `BoolExpr` of PostgreSQL is. A field that holds a tree names [`chains`]
//! in `#[serde(with = ..)]`: the tree is then written with its chains as
//! lists and read with the chains made again, and no code can leave out one
//! of the two steps.

use std::borrow::Borrow;
use std::fmt;

use serde::de::{self, DeserializeOwned, DeserializeSeed, Visitor};
use serde::ser::{self, Serialize};
use turso_core::ast::{Expr, Operator};
use turso_core::WalkControl;

/// The most levels that the text of a stored expression can have. A level
/// is a list, a node with fields, or a node of a kind that has fields.
///
/// An operator with its operands takes three levels, and so does a call
/// with its arguments. The parser of tursopg refuses a statement that nests
/// more than 100 levels of its own, which is about 50 operators or calls
/// in one another. The typer can put a conversion around each of them. A
/// chain of AND or of OR is a list in the text, so the number of its terms
/// does not count.
#[turso_macros::keep_visibility("the code that stores expressions in the catalog calls it")]
pub(crate) const MAX_DEPTH: usize = 512;

/// The most levels of a text that the writer and the reader handle on the
/// stack of their caller. Most expressions have fewer. A debug build takes
/// about 10 KiB of stack for a level, so this many levels take less than
/// 1 MiB.
const INLINE_DEPTH: usize = 64;

/// The stack of the thread that writes or reads a text with more than
/// [`INLINE_DEPTH`] levels. It is three times what [`MAX_DEPTH`] levels take
/// in a debug build.
const DEEP_STACK_BYTES: usize = 16 << 20;

/// Why a value has no text, or a text has no value.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Error {
    /// The value or the text has more than [`MAX_DEPTH`] levels.
    TooDeep,
    /// The text is not a text of [`to_text`] for the type that is read, or
    /// the value has a part that the text has no form for.
    Invalid(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::TooDeep => write!(f, "more than {MAX_DEPTH} levels"),
            Error::Invalid(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for Error {}

impl ser::Error for Error {
    fn custom<T: fmt::Display>(message: T) -> Self {
        Error::Invalid(message.to_string())
    }
}

impl de::Error for Error {
    fn custom<T: fmt::Display>(message: T) -> Self {
        Error::Invalid(message.to_string())
    }
}

/// The text of `value`.
#[turso_macros::keep_visibility("the code that stores expressions in the catalog calls it")]
pub(crate) fn to_text<T: Serialize + Sync>(value: &T) -> Result<String, Error> {
    match write(value, INLINE_DEPTH) {
        Err(Error::TooDeep) => on_deep_stack(|| write(value, MAX_DEPTH)),
        written => written,
    }
}

/// The value that `text`, a text of [`to_text`], holds.
#[turso_macros::keep_visibility("the code that stores expressions in the catalog calls it")]
pub(crate) fn from_text<T: DeserializeOwned + Send>(text: &str) -> Result<T, Error> {
    match read(text, INLINE_DEPTH) {
        Err(Error::TooDeep) => on_deep_stack(|| read(text, MAX_DEPTH)),
        value => value,
    }
}

/// How a field that holds a tree is written and read: name this module in
/// `#[serde(with = ..)]` on the field.
pub(crate) mod chains {
    use super::{chains_to_lists, lists_to_chains, Borrow, Expr};
    use serde::{de, ser, Deserialize, Serialize};

    /// Writes `tree` with each chain of AND or of OR as one list.
    #[turso_macros::keep_visibility("the code that stores expressions in the catalog calls it")]
    pub(crate) fn serialize<T: Borrow<Expr>, S: ser::Serializer>(
        tree: &T,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let mut tree = tree.borrow().clone();
        chains_to_lists(&mut tree).map_err(ser::Error::custom)?;
        tree.serialize(serializer)
    }

    /// Reads a tree that [`serialize`] wrote, with its chains.
    #[turso_macros::keep_visibility("the code that stores expressions in the catalog calls it")]
    pub(crate) fn deserialize<'de, D: de::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Expr, D::Error> {
        let mut tree = Expr::deserialize(deserializer)?;
        lists_to_chains(&mut tree).map_err(de::Error::custom)?;
        Ok(tree)
    }
}

/// The fewest terms of a chain that [`chains_to_lists`] makes a list. A
/// chain with fewer terms stays as it is.
const LIST_TERMS: usize = 3;

/// Makes each chain of AND or of OR in `tree` one node with the list of
/// its terms, so that the text of `tree` has one level for the chain and
/// not one for each term. The chain `((a OR b) OR c)` becomes the node
/// `[a, b, c] OR []`, which no statement makes.
fn chains_to_lists(tree: &mut Expr) -> Result<(), Error> {
    let mut has_list = false;
    turso_core::walk_expr_mut(tree, &mut |node: &mut Expr| {
        let Expr::Binary(_, operator @ (Operator::And | Operator::Or), _) = node else {
            return Ok(WalkControl::Continue);
        };
        let operator = *operator;
        if is_list_of_terms(node) {
            has_list = true;
            return Ok(WalkControl::Continue);
        }
        let mut count = 1;
        let mut left = &*node;
        while let Expr::Binary(next, same, _) = left {
            if *same != operator {
                break;
            }
            count += 1;
            left = next;
        }
        if count < LIST_TERMS {
            return Ok(WalkControl::Continue);
        }
        let mut terms = Vec::with_capacity(count);
        let mut rest = std::mem::replace(node, Expr::Parenthesized(Vec::new()));
        loop {
            match rest {
                Expr::Binary(left, same, right) if same == operator => {
                    terms.push(right);
                    rest = *left;
                }
                first => {
                    terms.push(Box::new(first));
                    break;
                }
            }
        }
        terms.reverse();
        *node = Expr::Binary(
            Box::new(Expr::Parenthesized(terms)),
            operator,
            Box::new(Expr::Parenthesized(Vec::new())),
        );
        Ok(WalkControl::Continue)
    })
    .expect("the walk does not fail");
    if has_list {
        // The text of this tree would read back as a different tree.
        return Err(Error::Invalid(
            "the tree has a node that is the list of a chain".to_string(),
        ));
    }
    Ok(())
}

/// Makes each node of [`chains_to_lists`] in `tree` the chain again.
fn lists_to_chains(tree: &mut Expr) -> Result<(), Error> {
    let mut has_short_list = false;
    turso_core::walk_expr_mut(tree, &mut |node: &mut Expr| {
        if !is_list_of_terms(node) {
            return Ok(WalkControl::Continue);
        }
        let Expr::Binary(list, operator, _) =
            std::mem::replace(node, Expr::Parenthesized(Vec::new()))
        else {
            unreachable!("a list of terms is a binary node");
        };
        let Expr::Parenthesized(terms) = *list else {
            unreachable!("the left operand of a list of terms is the list");
        };
        if terms.len() < LIST_TERMS {
            has_short_list = true;
            return Ok(WalkControl::SkipChildren);
        }
        let mut terms = terms.into_iter();
        let first = terms.next().expect("the list has terms");
        // The walk goes on into the chain without a call of its own for
        // each term, so a long chain does not use up the stack here.
        *node = *terms.fold(first, |chain, term| {
            Box::new(Expr::Binary(chain, operator, term))
        });
        Ok(WalkControl::Continue)
    })
    .expect("the walk does not fail");
    if has_short_list {
        return Err(Error::Invalid(
            "the list of a chain has too few terms".to_string(),
        ));
    }
    Ok(())
}

/// Whether `node` is a node that [`chains_to_lists`] makes.
fn is_list_of_terms(node: &Expr) -> bool {
    let Expr::Binary(terms, Operator::And | Operator::Or, end) = node else {
        return false;
    };
    matches!(**terms, Expr::Parenthesized(_))
        && matches!(&**end, Expr::Parenthesized(none) if none.is_empty())
}

/// Runs `work` on a thread with a stack of [`DEEP_STACK_BYTES`].
fn on_deep_stack<R: Send>(work: impl FnOnce() -> Result<R, Error> + Send) -> Result<R, Error> {
    std::thread::scope(|scope| {
        let thread = std::thread::Builder::new()
            .stack_size(DEEP_STACK_BYTES)
            .spawn_scoped(scope, work);
        match thread {
            Ok(thread) => thread
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic)),
            // Without the thread, only a text of [`INLINE_DEPTH`] levels is safe.
            Err(_) => Err(Error::TooDeep),
        }
    })
}

/// The text of `value`, when it has at most `limit` levels.
fn write<T: Serialize>(value: &T, limit: usize) -> Result<String, Error> {
    let mut writer = Writer {
        text: String::new(),
        depth: 0,
        limit,
    };
    value.serialize(&mut writer)?;
    Ok(writer.text)
}

/// The value of `text`, when it has at most `limit` levels.
fn read<T: DeserializeOwned>(text: &str, limit: usize) -> Result<T, Error> {
    let mut reader = Reader {
        rest: text.as_bytes(),
        depth: 0,
        limit,
    };
    let value = T::deserialize(&mut reader)?;
    reader.skip_spaces();
    if reader.rest.is_empty() {
        Ok(value)
    } else {
        Err(Error::Invalid("text after the value".to_string()))
    }
}

struct Writer {
    text: String,
    /// The number of levels that are open.
    depth: usize,
    /// The most levels that can be open.
    limit: usize,
}

impl Writer {
    /// Writes `part` after a space, unless it is the first part of the text
    /// or of a level.
    fn part(&mut self, part: &str) {
        if !matches!(self.text.as_bytes().last(), None | Some(b'[' | b'(' | b'<')) {
            self.text.push(' ');
        }
        self.text.push_str(part);
    }

    fn number(&mut self, number: impl fmt::Display) {
        self.part(&number.to_string());
    }

    fn open(&mut self, opener: &str) -> Result<(), Error> {
        if self.depth == self.limit {
            return Err(Error::TooDeep);
        }
        self.depth += 1;
        self.part(opener);
        Ok(())
    }

    fn close(&mut self, closer: char) {
        self.depth -= 1;
        self.text.push(closer);
    }

    /// Opens a node of the kind `variant` that has fields.
    fn open_variant(&mut self, variant: &str) -> Result<(), Error> {
        self.open("<")?;
        self.text.push_str(variant);
        Ok(())
    }
}

/// A level that the writer has open, with the character that closes it.
struct Level<'a> {
    writer: &'a mut Writer,
    closer: char,
}

impl Level<'_> {
    fn field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Error> {
        value.serialize(&mut *self.writer)
    }

    fn end(self) -> Result<(), Error> {
        self.writer.close(self.closer);
        Ok(())
    }
}

macro_rules! write_numbers {
    ($($method:ident: $ty:ty),*) => {
        $(fn $method(self, value: $ty) -> Result<(), Error> {
            self.number(value);
            Ok(())
        })*
    };
}

impl<'a> ser::Serializer for &'a mut Writer {
    type Ok = ();
    type Error = Error;
    type SerializeSeq = Level<'a>;
    type SerializeTuple = Level<'a>;
    type SerializeTupleStruct = Level<'a>;
    type SerializeTupleVariant = Level<'a>;
    type SerializeMap = Level<'a>;
    type SerializeStruct = Level<'a>;
    type SerializeStructVariant = Level<'a>;

    write_numbers!(
        serialize_i8: i8, serialize_i16: i16, serialize_i32: i32, serialize_i64: i64,
        serialize_i128: i128, serialize_u8: u8, serialize_u16: u16, serialize_u32: u32,
        serialize_u64: u64, serialize_u128: u128
    );

    fn serialize_bool(self, value: bool) -> Result<(), Error> {
        self.part(if value { "t" } else { "f" });
        Ok(())
    }

    fn serialize_f32(self, value: f32) -> Result<(), Error> {
        self.number(value.to_bits());
        Ok(())
    }

    fn serialize_f64(self, value: f64) -> Result<(), Error> {
        self.number(value.to_bits());
        Ok(())
    }

    fn serialize_char(self, value: char) -> Result<(), Error> {
        self.number(u32::from(value));
        Ok(())
    }

    fn serialize_str(self, value: &str) -> Result<(), Error> {
        self.serialize_bytes(value.as_bytes())?;
        Ok(())
    }

    fn serialize_bytes(self, value: &[u8]) -> Result<(), Error> {
        // The bytes of a text stay as they are, so the result is a text. The
        // typed tree has no other bytes.
        let Ok(value) = std::str::from_utf8(value) else {
            return Err(Error::Invalid("bytes that are not a text".to_string()));
        };
        self.part(&format!("{}:{value}", value.len()));
        Ok(())
    }

    fn serialize_none(self) -> Result<(), Error> {
        self.part("~");
        Ok(())
    }

    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> Result<(), Error> {
        self.part("?");
        value.serialize(self)
    }

    fn serialize_unit(self) -> Result<(), Error> {
        self.part("~");
        Ok(())
    }

    fn serialize_unit_struct(self, _name: &'static str) -> Result<(), Error> {
        self.serialize_unit()
    }

    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
    ) -> Result<(), Error> {
        self.part(&format!("<{variant}>"));
        Ok(())
    }

    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        _name: &'static str,
        value: &T,
    ) -> Result<(), Error> {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<(), Error> {
        self.open_variant(variant)?;
        value.serialize(&mut *self)?;
        self.close('>');
        Ok(())
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<Level<'a>, Error> {
        let Some(len) = len else {
            return Err(Error::Invalid("a list without a length".to_string()));
        };
        self.open("[")?;
        self.number(len);
        Ok(Level {
            writer: self,
            closer: ']',
        })
    }

    fn serialize_tuple(self, _len: usize) -> Result<Level<'a>, Error> {
        self.open("(")?;
        Ok(Level {
            writer: self,
            closer: ')',
        })
    }

    fn serialize_tuple_struct(self, _name: &'static str, len: usize) -> Result<Level<'a>, Error> {
        self.serialize_tuple(len)
    }

    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        _len: usize,
    ) -> Result<Level<'a>, Error> {
        self.open_variant(variant)?;
        Ok(Level {
            writer: self,
            closer: '>',
        })
    }

    fn serialize_map(self, len: Option<usize>) -> Result<Level<'a>, Error> {
        // A map is the list of its keys and values.
        self.serialize_seq(len)
    }

    fn serialize_struct(self, _name: &'static str, len: usize) -> Result<Level<'a>, Error> {
        self.serialize_tuple(len)
    }

    fn serialize_struct_variant(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Level<'a>, Error> {
        self.serialize_tuple_variant(name, index, variant, len)
    }

    fn is_human_readable(&self) -> bool {
        false
    }
}

impl ser::SerializeSeq for Level<'_> {
    type Ok = ();
    type Error = Error;

    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Error> {
        self.field(value)
    }

    fn end(self) -> Result<(), Error> {
        Level::end(self)
    }
}

impl ser::SerializeTuple for Level<'_> {
    type Ok = ();
    type Error = Error;

    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Error> {
        self.field(value)
    }

    fn end(self) -> Result<(), Error> {
        Level::end(self)
    }
}

impl ser::SerializeTupleStruct for Level<'_> {
    type Ok = ();
    type Error = Error;

    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Error> {
        self.field(value)
    }

    fn end(self) -> Result<(), Error> {
        Level::end(self)
    }
}

impl ser::SerializeTupleVariant for Level<'_> {
    type Ok = ();
    type Error = Error;

    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Error> {
        self.field(value)
    }

    fn end(self) -> Result<(), Error> {
        Level::end(self)
    }
}

impl ser::SerializeMap for Level<'_> {
    type Ok = ();
    type Error = Error;

    fn serialize_key<T: ?Sized + Serialize>(&mut self, key: &T) -> Result<(), Error> {
        self.field(key)
    }

    fn serialize_value<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Error> {
        self.field(value)
    }

    fn end(self) -> Result<(), Error> {
        Level::end(self)
    }
}

impl ser::SerializeStruct for Level<'_> {
    type Ok = ();
    type Error = Error;

    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        _key: &'static str,
        value: &T,
    ) -> Result<(), Error> {
        self.field(value)
    }

    fn end(self) -> Result<(), Error> {
        Level::end(self)
    }
}

impl ser::SerializeStructVariant for Level<'_> {
    type Ok = ();
    type Error = Error;

    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        _key: &'static str,
        value: &T,
    ) -> Result<(), Error> {
        self.field(value)
    }

    fn end(self) -> Result<(), Error> {
        Level::end(self)
    }
}

struct Reader<'de> {
    /// The text that is not read yet.
    rest: &'de [u8],
    /// The number of levels that are open.
    depth: usize,
    /// The most levels that can be open.
    limit: usize,
}

fn invalid<T>(what: &str) -> Result<T, Error> {
    Err(Error::Invalid(format!("the text has no {what} here")))
}

impl<'de> Reader<'de> {
    fn skip_spaces(&mut self) {
        while let [b' ', rest @ ..] = self.rest {
            self.rest = rest;
        }
    }

    /// The next byte, after the spaces before it.
    fn peek(&mut self) -> Option<u8> {
        self.skip_spaces();
        self.rest.first().copied()
    }

    /// Reads `byte`, which is the next one. False when it is another one.
    fn take(&mut self, byte: u8) -> bool {
        let found = self.peek() == Some(byte);
        if found {
            self.rest = &self.rest[1..];
        }
        found
    }

    fn open(&mut self, opener: u8, what: &str) -> Result<(), Error> {
        if !self.take(opener) {
            return invalid(what);
        }
        if self.depth == self.limit {
            return Err(Error::TooDeep);
        }
        self.depth += 1;
        Ok(())
    }

    fn close(&mut self, closer: u8) -> Result<(), Error> {
        if !self.take(closer) {
            return invalid("end of a level");
        }
        self.depth -= 1;
        Ok(())
    }

    /// The part up to the next space or the end of a level.
    fn word(&mut self) -> &'de str {
        self.skip_spaces();
        let end = self
            .rest
            .iter()
            .position(|byte| matches!(byte, b' ' | b']' | b')' | b'>' | b':'))
            .unwrap_or(self.rest.len());
        let (word, rest) = self.rest.split_at(end);
        self.rest = rest;
        // The word ends before an ASCII byte or at the end of a text.
        std::str::from_utf8(word).unwrap_or("")
    }

    fn number<T: std::str::FromStr>(&mut self) -> Result<T, Error> {
        match self.word().parse() {
            Ok(number) => Ok(number),
            Err(_) => invalid("number"),
        }
    }

    fn text(&mut self) -> Result<&'de str, Error> {
        let len: usize = self.number()?;
        if !self.take(b':') || self.rest.len() < len {
            return invalid("text");
        }
        let (text, rest) = self.rest.split_at(len);
        self.rest = rest;
        match std::str::from_utf8(text) {
            Ok(text) => Ok(text),
            Err(_) => invalid("text"),
        }
    }

    /// Reads the fields of a level that ends with `closer`.
    fn fields<V: Visitor<'de>>(&mut self, closer: u8, visitor: V) -> Result<V::Value, Error> {
        let value = visitor.visit_seq(Fields {
            reader: self,
            closer,
            left: None,
        })?;
        self.close(closer)?;
        Ok(value)
    }
}

macro_rules! read_numbers {
    ($($method:ident => $visit:ident),*) => {
        $(fn $method<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
            visitor.$visit(self.number()?)
        })*
    };
}

impl<'de> de::Deserializer<'de> for &mut Reader<'de> {
    type Error = Error;

    read_numbers!(
        deserialize_i8 => visit_i8, deserialize_i16 => visit_i16, deserialize_i32 => visit_i32,
        deserialize_i64 => visit_i64, deserialize_i128 => visit_i128, deserialize_u8 => visit_u8,
        deserialize_u16 => visit_u16, deserialize_u32 => visit_u32, deserialize_u64 => visit_u64,
        deserialize_u128 => visit_u128
    );

    fn deserialize_any<V: Visitor<'de>>(self, _visitor: V) -> Result<V::Value, Error> {
        // The text does not say what kind of value a part is.
        invalid("value whose kind the reader knows")
    }

    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match self.word() {
            "t" => visitor.visit_bool(true),
            "f" => visitor.visit_bool(false),
            _ => invalid("boolean"),
        }
    }

    fn deserialize_f32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_f32(f32::from_bits(self.number()?))
    }

    fn deserialize_f64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_f64(f64::from_bits(self.number()?))
    }

    fn deserialize_char<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match char::from_u32(self.number()?) {
            Some(value) => visitor.visit_char(value),
            None => invalid("character"),
        }
    }

    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_borrowed_str(self.text()?)
    }

    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_str(visitor)
    }

    fn deserialize_bytes<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_borrowed_bytes(self.text()?.as_bytes())
    }

    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_bytes(visitor)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if self.take(b'~') {
            visitor.visit_none()
        } else if self.take(b'?') {
            visitor.visit_some(self)
        } else {
            invalid("value that can be absent")
        }
    }

    fn deserialize_unit<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if self.take(b'~') {
            visitor.visit_unit()
        } else {
            invalid("empty value")
        }
    }

    fn deserialize_unit_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Error> {
        self.deserialize_unit(visitor)
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Error> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.open(b'[', "list")?;
        let left = Some(self.number()?);
        let value = visitor.visit_seq(Fields {
            reader: self,
            closer: b']',
            left,
        })?;
        self.close(b']')?;
        Ok(value)
    }

    fn deserialize_tuple<V: Visitor<'de>>(
        self,
        _len: usize,
        visitor: V,
    ) -> Result<V::Value, Error> {
        self.open(b'(', "node")?;
        self.fields(b')', visitor)
    }

    fn deserialize_tuple_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, Error> {
        self.deserialize_tuple(len, visitor)
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.open(b'[', "list")?;
        let left = Some(self.number()?);
        let value = visitor.visit_map(Fields {
            reader: self,
            closer: b']',
            left,
        })?;
        self.close(b']')?;
        Ok(value)
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        self.deserialize_tuple(fields.len(), visitor)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        if !self.take(b'<') {
            return invalid("node of a kind");
        }
        let variant = self.word();
        visitor.visit_enum(Kind {
            reader: self,
            variant,
        })
    }

    fn deserialize_identifier<V: Visitor<'de>>(self, _visitor: V) -> Result<V::Value, Error> {
        // [Kind] gives the name of a kind, and a node has no field names.
        invalid("name")
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(self, _visitor: V) -> Result<V::Value, Error> {
        invalid("part that the reader can skip")
    }

    fn is_human_readable(&self) -> bool {
        false
    }
}

/// The fields of a level that the reader has open, up to `closer`.
struct Fields<'a, 'de> {
    reader: &'a mut Reader<'de>,
    closer: u8,
    /// How many elements of a list are not read yet. None for a node: its
    /// fields end at `closer`.
    left: Option<usize>,
}

impl Fields<'_, '_> {
    /// Whether the level has another field. Counts the field as read.
    fn has_next(&mut self) -> bool {
        match &mut self.left {
            Some(0) => false,
            Some(left) => {
                *left -= 1;
                true
            }
            None => self.reader.peek() != Some(self.closer),
        }
    }
}

impl<'de> de::SeqAccess<'de> for Fields<'_, 'de> {
    type Error = Error;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, Error> {
        if !self.has_next() {
            return Ok(None);
        }
        seed.deserialize(&mut *self.reader).map(Some)
    }

    fn size_hint(&self) -> Option<usize> {
        // A length that the text gives is not a reason to allocate.
        None
    }
}

impl<'de> de::MapAccess<'de> for Fields<'_, 'de> {
    type Error = Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Error> {
        if !self.has_next() {
            return Ok(None);
        }
        seed.deserialize(&mut *self.reader).map(Some)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> Result<V::Value, Error> {
        seed.deserialize(&mut *self.reader)
    }
}

/// A node of a kind, after the reader read `<` and the name of the kind.
struct Kind<'a, 'de> {
    reader: &'a mut Reader<'de>,
    variant: &'de str,
}

impl<'a, 'de> de::EnumAccess<'de> for Kind<'a, 'de> {
    type Error = Error;
    type Variant = KindFields<'a, 'de>;

    fn variant_seed<V: DeserializeSeed<'de>>(
        self,
        seed: V,
    ) -> Result<(V::Value, Self::Variant), Error> {
        let name: de::value::BorrowedStrDeserializer<'de, Error> =
            de::value::BorrowedStrDeserializer::new(self.variant);
        let kind = seed.deserialize(name)?;
        Ok((
            kind,
            KindFields {
                reader: self.reader,
            },
        ))
    }
}

/// The fields of a node of a kind, up to `>`.
struct KindFields<'a, 'de> {
    reader: &'a mut Reader<'de>,
}

impl KindFields<'_, '_> {
    /// Opens the level of a kind that has fields.
    fn open(&mut self) -> Result<(), Error> {
        if self.reader.depth == self.reader.limit {
            return Err(Error::TooDeep);
        }
        self.reader.depth += 1;
        Ok(())
    }
}

impl<'de> de::VariantAccess<'de> for KindFields<'_, 'de> {
    type Error = Error;

    fn unit_variant(self) -> Result<(), Error> {
        if self.reader.take(b'>') {
            Ok(())
        } else {
            invalid("end of a node without fields")
        }
    }

    fn newtype_variant_seed<T: DeserializeSeed<'de>>(mut self, seed: T) -> Result<T::Value, Error> {
        self.open()?;
        let value = seed.deserialize(&mut *self.reader)?;
        self.reader.close(b'>')?;
        Ok(value)
    }

    fn tuple_variant<V: Visitor<'de>>(
        mut self,
        _len: usize,
        visitor: V,
    ) -> Result<V::Value, Error> {
        self.open()?;
        self.reader.fields(b'>', visitor)
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        self.tuple_variant(fields.len(), visitor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use turso_core::ast::{self, Typed};

    fn column(column: usize) -> Expr {
        Expr::Column {
            database: None,
            table: ast::TableInternalId::SELF_TABLE,
            column,
            is_rowid_alias: false,
        }
    }

    /// `operand` and a constant as the operands of an operator: three levels.
    fn operator(operand: Expr) -> Expr {
        let constant = Typed::Const {
            value: ast::Datum::Text("a b".to_string()),
            ty: ast::DialectType::plain(ast::TypeId(25)),
            collation: ast::CollationId(100),
        };
        Expr::Typed(Box::new(Typed::Op {
            operator: ast::OperatorId(98),
            function: ast::FunctionId(67),
            args: vec![operand, Expr::Typed(Box::new(constant))],
            result: ast::TypeId(16),
            collation: ast::CollationId::NONE,
            input_collation: ast::CollationId(100),
        }))
    }

    /// An expression with `operators` operators in one another.
    fn nested(operators: usize) -> Expr {
        (0..operators).fold(column(2), |operand, _| operator(operand))
    }

    #[test]
    fn the_text_of_a_tree_gives_the_same_tree() {
        let tree = operator(column(2));
        let text = to_text(&tree).unwrap();
        assert_eq!(
            text,
            "<Typed <Op 98 67 [2 <Column ~ 0 2 f> <Typed <Const <Text 3:a b> (25 -1) 100>>] \
             16 0 100>>"
        );
        assert_eq!(from_text::<Expr>(&text), Ok(tree));
    }

    #[test]
    fn a_text_that_is_not_of_the_writer_has_no_value() {
        for text in [
            "",
            "<Typed",
            "<Column ~ 0 2 f> x",
            "<NoSuchKind>",
            "<Column ~ 0 x f>",
            r#"{"adbin":16390}"#,
        ] {
            assert!(
                matches!(from_text::<Expr>(text), Err(Error::Invalid(_))),
                "{text}"
            );
        }
    }

    /// The writer and the reader have the same limit, so the reader reads
    /// each text that the writer makes. The test thread has a stack of
    /// 2 MiB, which the deepest text must not use up.
    #[test]
    fn the_depth_of_a_text_has_a_limit() {
        // An operator takes three levels: the node, its kind and its list.
        // Its constant takes three more.
        let deepest = nested((MAX_DEPTH - 3) / 3);
        let text = to_text(&deepest).unwrap();
        assert_eq!(from_text::<Expr>(&text), Ok(deepest));

        let too_deep = nested(MAX_DEPTH / 3 + 1);
        assert_eq!(to_text(&too_deep), Err(Error::TooDeep));
        // A text with four more levels, which the writer does not make.
        let text = format!("<Parenthesized [1 <Parenthesized [1 {text}]>]>");
        assert_eq!(from_text::<Expr>(&text), Err(Error::TooDeep));
    }

    /// A chain of `terms` terms of `operator`: one level for each term.
    fn chain(operator: Operator, terms: usize) -> Expr {
        (1..terms).fold(self::operator(column(0)), |chain, term| {
            Expr::Binary(
                Box::new(chain),
                operator,
                Box::new(self::operator(column(term))),
            )
        })
    }

    /// A value with a tree, as the code that stores an expression has it.
    #[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Stored {
        #[serde(with = "chains")]
        tree: Expr,
    }

    /// PostgreSQL accepts a CHECK with 600 terms of OR. The chain has more
    /// levels than the text can have, and the list has not.
    #[test]
    fn a_long_chain_of_or_is_a_list_in_the_text() {
        let tree = chain(Operator::Or, 600);
        assert_eq!(to_text(&tree), Err(Error::TooDeep));

        let stored = Stored { tree };
        let text = to_text(&stored).unwrap();
        assert!(text.starts_with("(<Binary <Parenthesized [600 <Typed <Op "));
        assert!(text.ends_with("]> <Or> <Parenthesized [0]>>)"));
        assert_eq!(from_text::<Stored>(&text), Ok(stored));
    }

    /// The tree that is read has the chains of the tree that was written:
    /// a chain that is the right operand of its own operator stays one, and
    /// so does a chain in a term of another chain.
    #[test]
    fn a_tree_with_lists_gives_the_same_chains() {
        let and =
            |left: Expr, right: Expr| Expr::Binary(Box::new(left), Operator::And, Box::new(right));
        let tree = and(
            and(
                and(chain(Operator::Or, 4), chain(Operator::And, 2)),
                chain(Operator::And, 3),
            ),
            operator(chain(Operator::Or, 3)),
        );
        let stored = Stored { tree };
        let text = to_text(&stored).unwrap();
        // The text has the lists, not the chains.
        assert_ne!(text, format!("({})", to_text(&stored.tree).unwrap()));
        assert_eq!(from_text::<Stored>(&text), Ok(stored));

        // Two terms stay a chain.
        let short = Stored {
            tree: chain(Operator::And, 2),
        };
        assert_eq!(
            to_text(&short).unwrap(),
            format!("({})", to_text(&short.tree).unwrap())
        );
    }

    /// A tree that already has the node of a list has no text, and a list
    /// that the writer does not make has no tree.
    #[test]
    fn a_list_that_is_not_of_a_chain_is_refused() {
        let list = |terms: Vec<Expr>| {
            Expr::Binary(
                Box::new(Expr::Parenthesized(
                    terms.into_iter().map(Box::new).collect(),
                )),
                Operator::Or,
                Box::new(Expr::Parenthesized(Vec::new())),
            )
        };
        let tree = list(vec![column(0), column(1), column(2)]);
        assert!(matches!(to_text(&Stored { tree }), Err(Error::Invalid(_))));
        let text = format!("({})", to_text(&list(vec![column(0), column(1)])).unwrap());
        assert!(matches!(from_text::<Stored>(&text), Err(Error::Invalid(_))));
    }
}
