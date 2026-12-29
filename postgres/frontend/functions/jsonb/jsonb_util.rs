//! Port of `src/backend/utils/adt/jsonb_util.c`: the stored form of
//! `jsonb`, the conversion between it and [JsonbValue], and the iteration,
//! comparison, containment and hashing of stored values.
//!
//! The module documentation of `jsonb.rs` describes the stored form.

use std::borrow::Cow;
use std::cell::RefCell;
use std::cmp::Ordering;

use turso_core::{Result, Value};

use crate::functions::call::Call;
use crate::functions::error::{
    ereport, ERRCODE_DUPLICATE_JSON_OBJECT_KEY_VALUE, ERRCODE_INTERNAL_ERROR,
    ERRCODE_PROGRAM_LIMIT_EXCEEDED,
};
use crate::functions::hashfn::{hash_bytes, hash_bytes_extended, hash_bytes_uint32_extended};
use crate::functions::numeric::{cmp_numerics, get_numeric, numeric_out_internal};
use crate::functions::pg_locale::DEFAULT_COLLATION_OID;
use crate::functions::stack_depth::{check_stack_depth, StackDepthGuard};
use crate::functions::varlena::{varstr_cmp, MAX_ALLOC_SIZE};

/// `JEntry`: the type and the length, or the end offset, of one child of a
/// container.
type JEntry = u32;

pub(super) const JENTRY_OFFLENMASK: u32 = 0x0FFF_FFFF;
const JENTRY_TYPEMASK: u32 = 0x7000_0000;
const JENTRY_HAS_OFF: u32 = 0x8000_0000;

/// The values of the type bits of a `JEntry`.
const JENTRY_ISSTRING: u32 = 0x0000_0000;
const JENTRY_ISNUMERIC: u32 = 0x1000_0000;
const JENTRY_ISBOOL_FALSE: u32 = 0x2000_0000;
const JENTRY_ISBOOL_TRUE: u32 = 0x3000_0000;
const JENTRY_ISNULL: u32 = 0x4000_0000;
/// An array or an object.
const JENTRY_ISCONTAINER: u32 = 0x5000_0000;

/// `JB_OFFSET_STRIDE`: each child whose index is a multiple of this has its
/// end offset in its `JEntry`. The other children have their length. Only
/// the writer uses this number. A reader looks at `JENTRY_HAS_OFF`.
const JB_OFFSET_STRIDE: usize = 32;

/// The mask of the count in the header of a container, and the flags of
/// the header.
const JB_CMASK: u32 = 0x0FFF_FFFF;
const JB_FSCALAR: u32 = 0x1000_0000;
pub(in crate::functions) const JB_FOBJECT: u32 = 0x2000_0000;
pub(in crate::functions) const JB_FARRAY: u32 = 0x4000_0000;

/// The bytes of a `JsonbValue` and of a `JsonbPair` in PostgreSQL on a
/// 64-bit computer. The limits of the number of elements come from them.
const SIZEOF_JSONB_VALUE: usize = 32;
const SIZEOF_JSONB_PAIR: usize = 72;

/// `JSONB_MAX_ELEMS` and `JSONB_MAX_PAIRS`: the most elements of an array
/// and the most pairs of an object.
const JSONB_MAX_ELEMS: usize = MAX_ALLOC_SIZE / SIZEOF_JSONB_VALUE;
const JSONB_MAX_PAIRS: usize = MAX_ALLOC_SIZE / SIZEOF_JSONB_PAIR;

/// `JBE_OFFLENFLD`.
fn jbe_offlenfld(je: JEntry) -> u32 {
    je & JENTRY_OFFLENMASK
}

/// `JBE_HAS_OFF`.
fn jbe_has_off(je: JEntry) -> bool {
    je & JENTRY_HAS_OFF != 0
}

/// `JBE_ADVANCE_OFFSET`: moves `offset` to the start of the data of the
/// child after the child of `je`.
fn jbe_advance_offset(offset: &mut u32, je: JEntry) {
    if jbe_has_off(je) {
        *offset = jbe_offlenfld(je);
    } else {
        *offset += jbe_offlenfld(je);
    }
}

/// `JsonbContainer`: an array or an object in the stored form. The bytes
/// start at the header of the container and end at the end of its data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::functions) struct JsonbContainer<'a> {
    data: &'a [u8],
}

impl<'a> JsonbContainer<'a> {
    /// The container whose bytes are `data`.
    pub(in crate::functions) fn new(data: &'a [u8]) -> Self {
        assert!(data.len() >= 4, "a jsonb container has a header");
        Self { data }
    }

    /// The bytes of the container.
    pub(in crate::functions) fn as_bytes(self) -> &'a [u8] {
        self.data
    }

    fn word(self, at: usize) -> u32 {
        let bytes = &self.data[at..at + 4];
        u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
    }

    fn header(self) -> u32 {
        self.word(0)
    }

    /// `JsonContainerSize`: the number of elements of an array or of pairs
    /// of an object.
    pub(in crate::functions) fn size(self) -> u32 {
        self.header() & JB_CMASK
    }

    /// `JsonContainerIsScalar`.
    pub(in crate::functions) fn is_scalar(self) -> bool {
        self.header() & JB_FSCALAR != 0
    }

    /// `JsonContainerIsObject`.
    pub(in crate::functions) fn is_object(self) -> bool {
        self.header() & JB_FOBJECT != 0
    }

    /// `JsonContainerIsArray`.
    pub(in crate::functions) fn is_array(self) -> bool {
        self.header() & JB_FARRAY != 0
    }

    /// `children[index]`.
    fn child(self, index: usize) -> JEntry {
        self.word(4 + 4 * index)
    }

    /// The offset in the bytes of the container of the data of its
    /// children: the bytes after the `JEntry` of each child.
    fn data_proper(self) -> usize {
        let children = self.size() as usize * if self.is_object() { 2 } else { 1 };
        4 + 4 * children
    }
}

/// `getJsonbOffset`: the offset of the data of the child `index` in the
/// data of the children of `jc`.
fn get_jsonb_offset(jc: JsonbContainer<'_>, index: usize) -> u32 {
    let mut offset = 0;
    // The start offset of the child is the end offset of the child before
    // it. Go back to the nearest child that has its end offset, and add the
    // lengths between.
    for i in (0..index).rev() {
        let child = jc.child(i);
        offset += jbe_offlenfld(child);
        if jbe_has_off(child) {
            break;
        }
    }
    offset
}

/// `getJsonbLength`: the length of the data of the child `index` of `jc`.
fn get_jsonb_length(jc: JsonbContainer<'_>, index: usize) -> u32 {
    let child = jc.child(index);
    if jbe_has_off(child) {
        jbe_offlenfld(child) - get_jsonb_offset(jc, index)
    } else {
        jbe_offlenfld(child)
    }
}

/// `enum jbvType`. The order of the types is the order of two values of
/// different types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::functions) enum JbvType {
    Null = 0x0,
    String,
    Numeric,
    Bool,
    Array = 0x10,
    Object,
    /// An array or an object in the stored form.
    Binary,
}

/// `JsonbValue`: a JSON value in memory.
///
/// A string is its bytes, which are UTF8. A number is the bytes of the
/// stored form of a `numeric`. A value that [jsonb_iterator_next] gives for
/// the start of an array or of an object has the count and no elements, as
/// in PostgreSQL.
///
/// PostgreSQL also has `jbvDatetime`, which only the jsonpath executor
/// makes. It is not here.
#[derive(Debug, Clone, Default)]
pub(in crate::functions) enum JsonbValue<'a> {
    #[default]
    Null,
    String(Cow<'a, [u8]>),
    Numeric(Cow<'a, [u8]>),
    Bool(bool),
    Array {
        n_elems: usize,
        elems: Vec<JsonbValue<'a>>,
        /// Whether the array is the array of one element that holds a
        /// scalar at the top level.
        raw_scalar: bool,
    },
    Object {
        n_pairs: usize,
        pairs: Vec<JsonbPair<'a>>,
    },
    Binary(JsonbContainer<'a>),
}

/// `JsonbPair`: a key and its value while an object is made.
#[derive(Debug, Clone)]
pub(in crate::functions) struct JsonbPair<'a> {
    /// A [JsonbValue::String].
    key: JsonbValue<'a>,
    value: JsonbValue<'a>,
    /// The index of the pair in the order of the input. The last pair of
    /// several pairs with one key wins.
    order: u32,
}

impl AsRef<Self> for JsonbPair<'_> {
    fn as_ref(&self) -> &Self {
        self
    }
}

impl<'a> JsonbValue<'a> {
    /// A string value with the bytes of `text`.
    pub(in crate::functions) fn string(text: impl Into<String>) -> Self {
        JsonbValue::String(Cow::Owned(text.into().into_bytes()))
    }

    /// A string value that borrows `text`.
    pub(super) fn borrowed_string(text: &'a str) -> Self {
        JsonbValue::String(Cow::Borrowed(text.as_bytes()))
    }

    /// A number value with the `numeric` datum `numeric`.
    pub(super) fn numeric(numeric: Value) -> Self {
        match numeric {
            Value::Blob(bytes) => JsonbValue::Numeric(Cow::Owned(bytes.to_vec())),
            other => panic!("{other:?} is not a numeric datum"),
        }
    }

    /// The value that starts the array of one element of a scalar at the
    /// top level.
    pub(super) fn raw_scalar_array() -> Self {
        JsonbValue::Array {
            n_elems: 1,
            elems: Vec::new(),
            raw_scalar: true,
        }
    }

    /// The field `type`.
    pub(in crate::functions) fn type_(&self) -> JbvType {
        match self {
            JsonbValue::Null => JbvType::Null,
            JsonbValue::String(_) => JbvType::String,
            JsonbValue::Numeric(_) => JbvType::Numeric,
            JsonbValue::Bool(_) => JbvType::Bool,
            JsonbValue::Array { .. } => JbvType::Array,
            JsonbValue::Object { .. } => JbvType::Object,
            JsonbValue::Binary(_) => JbvType::Binary,
        }
    }

    /// `IsAJsonbScalar`.
    pub(in crate::functions) fn is_scalar(&self) -> bool {
        self.type_() <= JbvType::Bool
    }

    /// The bytes of a string value.
    pub(in crate::functions) fn as_string(&self) -> &[u8] {
        match self {
            JsonbValue::String(bytes) => bytes,
            other => panic!("{other:?} is not a jsonb string"),
        }
    }

    /// `val.array.rawScalar` of an array value.
    pub(super) fn raw_scalar(&self) -> bool {
        match self {
            JsonbValue::Array { raw_scalar, .. } => *raw_scalar,
            other => panic!("{other:?} is not a jsonb array"),
        }
    }

    /// `val.array.nElems` of an array value, or `val.object.nPairs` of an
    /// object value.
    pub(in crate::functions) fn count(&self) -> usize {
        match self {
            JsonbValue::Array { n_elems, .. } => *n_elems,
            JsonbValue::Object { n_pairs, .. } => *n_pairs,
            other => panic!("{other:?} is not a jsonb array or object"),
        }
    }

    /// A value with the same content that borrows nothing.
    ///
    /// Only for a scalar: a transition function keeps scalars in the state
    /// of its aggregate, as PostgreSQL copies them to the memory of the
    /// aggregate.
    pub(super) fn into_owned_scalar(self) -> JsonbValue<'static> {
        match self {
            JsonbValue::Null => JsonbValue::Null,
            JsonbValue::Bool(value) => JsonbValue::Bool(value),
            JsonbValue::String(ref bytes) => JsonbValue::String(Cow::Owned(bytes.to_vec())),
            JsonbValue::Numeric(ref bytes) => JsonbValue::Numeric(Cow::Owned(bytes.to_vec())),
            ref other => panic!("{other:?} is not a jsonb scalar"),
        }
    }
}

/// The elements of an array or the values of an object that are an array
/// or an object, moved out of `value` to `pending`.
fn take_nested<'a>(value: &mut JsonbValue<'a>, pending: &mut Vec<JsonbValue<'a>>) {
    let nested = |value: &JsonbValue<'_>| {
        matches!(value, JsonbValue::Array { .. } | JsonbValue::Object { .. })
    };
    match value {
        JsonbValue::Array { elems, .. } => {
            for elem in elems.iter_mut().filter(|elem| nested(elem)) {
                pending.push(std::mem::take(elem));
            }
        }
        JsonbValue::Object { pairs, .. } => {
            for pair in pairs.iter_mut().filter(|pair| nested(&pair.value)) {
                pending.push(std::mem::take(&mut pair.value));
            }
        }
        _ => {}
    }
}

/// A value can have very many levels: [push_jsonb_value] makes a level
/// without a call for it. The drop that the compiler writes calls itself
/// for each level, so it can use all the stack. This drop keeps the values
/// that wait in a vector.
impl Drop for JsonbValue<'_> {
    fn drop(&mut self) {
        let mut pending = Vec::new();
        take_nested(self, &mut pending);
        while let Some(mut value) = pending.pop() {
            take_nested(&mut value, &mut pending);
        }
    }
}

/// `JsonbIteratorToken`. The order is the order of PostgreSQL's enum:
/// a token that is less than `BeginArray` has a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::functions) enum JsonbIteratorToken {
    Done,
    Key,
    Value,
    Elem,
    BeginArray,
    EndArray,
    BeginObject,
    EndObject,
}

/// `JsonbIterState`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JsonbIterState {
    ArrayStart,
    ArrayElem,
    ObjectStart,
    ObjectKey,
    ObjectValue,
}

/// One `JsonbIterator` of PostgreSQL: the place in one container.
#[derive(Debug, Clone, Copy)]
struct JsonbIteratorLevel<'a> {
    container: JsonbContainer<'a>,
    /// The number of elements of an array or of pairs of an object.
    n_elems: u32,
    /// Whether the container is the array that holds a scalar at the top
    /// level.
    is_scalar: bool,
    /// The offset in the container of the data of its children.
    data_proper: usize,
    /// The index of the current child.
    cur_index: u32,
    /// The offset of the data of the current child. For an object it is of
    /// the current key, and `cur_value_offset` is of the current value.
    cur_data_offset: u32,
    cur_value_offset: u32,
    state: JsonbIterState,
}

/// `JsonbIterator *`: an iterator over the values of a container and of
/// the containers in it. PostgreSQL has a list of iterators, one for each
/// level, that starts at the deepest. Here the deepest level is `current`
/// and the others are in `parents`. An iterator with no current level is
/// the NULL pointer of C: the iteration is done.
#[derive(Debug, Clone)]
pub(in crate::functions) struct JsonbIterator<'a> {
    current: Option<JsonbIteratorLevel<'a>>,
    parents: Vec<JsonbIteratorLevel<'a>>,
}

impl<'a> JsonbIterator<'a> {
    /// `(*it)->container`: the container of the deepest level.
    fn container(&self) -> JsonbContainer<'a> {
        self.level().container
    }

    /// Whether the iteration is done: the NULL pointer of C.
    fn is_done(&self) -> bool {
        self.current.is_none()
    }

    fn level(&self) -> &JsonbIteratorLevel<'a> {
        self.current.as_ref().expect("the iteration is not done")
    }

    fn level_mut(&mut self) -> &mut JsonbIteratorLevel<'a> {
        self.current.as_mut().expect("the iteration is not done")
    }

    /// `*it = iteratorFromContainer(container, *it)`.
    fn descend(&mut self, container: JsonbContainer<'a>) {
        let parent = self.current.replace(iterator_from_container(container));
        self.parents.extend(parent);
    }

    /// `*it = freeAndGetParent(*it)`.
    fn ascend(&mut self) {
        self.current = self.parents.pop();
    }
}

/// `JsonbIteratorInit`: an iterator at the start of `container`.
pub(in crate::functions) fn jsonb_iterator_init(
    container: JsonbContainer<'_>,
) -> JsonbIterator<'_> {
    JsonbIterator {
        current: Some(iterator_from_container(container)),
        parents: Vec::new(),
    }
}

/// `iteratorFromContainer`.
fn iterator_from_container(container: JsonbContainer<'_>) -> JsonbIteratorLevel<'_> {
    let (is_scalar, state) = match container.header() & (JB_FARRAY | JB_FOBJECT) {
        JB_FARRAY => {
            let is_scalar = container.is_scalar();
            // The container is an array or the array of one scalar.
            assert!(!is_scalar || container.size() == 1);
            (is_scalar, JsonbIterState::ArrayStart)
        }
        JB_FOBJECT => (false, JsonbIterState::ObjectStart),
        _ => panic!("unknown type of jsonb container"),
    };
    JsonbIteratorLevel {
        container,
        n_elems: container.size(),
        is_scalar,
        data_proper: container.data_proper(),
        cur_index: 0,
        cur_data_offset: 0,
        cur_value_offset: 0,
        state,
    }
}

/// `JsonbIteratorNext`: the next token of the iteration, with its value in
/// `val`.
///
/// With `skip_nested`, a container in the current container is one value
/// of the type [JsonbValue::Binary]. Without it, the iteration goes into
/// the container, and the caller sees no binary value.
///
/// `val` is null when the result is `Done`, `EndArray` or `EndObject`.
pub(in crate::functions) fn jsonb_iterator_next<'a>(
    it: &mut JsonbIterator<'a>,
    val: &mut JsonbValue<'a>,
    skip_nested: bool,
) -> JsonbIteratorToken {
    if it.is_done() {
        *val = JsonbValue::Null;
        return JsonbIteratorToken::Done;
    }

    // When the iteration goes into a container, the loop runs again for the
    // start of that container. It does not run a third time, because the
    // state of a new level is the start of an array or of an object.
    loop {
        let level = it.level_mut();
        match level.state {
            JsonbIterState::ArrayStart => {
                // The elements are not set: this is not a full conversion.
                *val = JsonbValue::Array {
                    n_elems: level.n_elems as usize,
                    elems: Vec::new(),
                    raw_scalar: level.is_scalar,
                };
                level.cur_index = 0;
                level.cur_data_offset = 0;
                level.cur_value_offset = 0;
                level.state = JsonbIterState::ArrayElem;
                return JsonbIteratorToken::BeginArray;
            }

            JsonbIterState::ArrayElem => {
                if level.cur_index >= level.n_elems {
                    // All the elements are done. The caller gets the
                    // iterator of the container around this one.
                    it.ascend();
                    *val = JsonbValue::Null;
                    return JsonbIteratorToken::EndArray;
                }

                let index = level.cur_index as usize;
                *val = fill_jsonb_value(
                    level.container,
                    index,
                    level.data_proper,
                    level.cur_data_offset,
                );
                jbe_advance_offset(&mut level.cur_data_offset, level.container.child(index));
                level.cur_index += 1;

                match val {
                    JsonbValue::Binary(container) if !skip_nested => {
                        // Go into the container.
                        let container = *container;
                        it.descend(container);
                    }
                    // A scalar, or a container that the caller does not
                    // want the iteration to go into.
                    _ => return JsonbIteratorToken::Elem,
                }
            }

            JsonbIterState::ObjectStart => {
                // The pairs are not set: this is not a full conversion.
                *val = JsonbValue::Object {
                    n_pairs: level.n_elems as usize,
                    pairs: Vec::new(),
                };
                level.cur_index = 0;
                level.cur_data_offset = 0;
                level.cur_value_offset = get_jsonb_offset(level.container, level.n_elems as usize);
                level.state = JsonbIterState::ObjectKey;
                return JsonbIteratorToken::BeginObject;
            }

            JsonbIterState::ObjectKey => {
                if level.cur_index >= level.n_elems {
                    // All the pairs are done. The caller gets the iterator
                    // of the container around this one.
                    it.ascend();
                    *val = JsonbValue::Null;
                    return JsonbIteratorToken::EndObject;
                }
                // The key of a pair.
                *val = fill_jsonb_value(
                    level.container,
                    level.cur_index as usize,
                    level.data_proper,
                    level.cur_data_offset,
                );
                assert!(
                    matches!(val, JsonbValue::String(_)),
                    "unexpected jsonb type as object key"
                );
                level.state = JsonbIterState::ObjectValue;
                return JsonbIteratorToken::Key;
            }

            JsonbIterState::ObjectValue => {
                level.state = JsonbIterState::ObjectKey;

                let key_index = level.cur_index as usize;
                let value_index = key_index + level.n_elems as usize;
                *val = fill_jsonb_value(
                    level.container,
                    value_index,
                    level.data_proper,
                    level.cur_value_offset,
                );

                jbe_advance_offset(&mut level.cur_data_offset, level.container.child(key_index));
                jbe_advance_offset(
                    &mut level.cur_value_offset,
                    level.container.child(value_index),
                );
                level.cur_index += 1;

                // The value can be a container. The iteration goes into it
                // when the caller wants that.
                match val {
                    JsonbValue::Binary(container) if !skip_nested => {
                        let container = *container;
                        it.descend(container);
                    }
                    _ => return JsonbIteratorToken::Value,
                }
            }
        }
    }
}

/// `fillJsonbValue`: the child `index` of `container` as a value. The data
/// of the child is at `offset` in the data of the children, which starts at
/// `base` in the container. The caller gives the offset, because it often
/// reads the children in order and has it already.
///
/// An array or an object is a [JsonbValue::Binary].
fn fill_jsonb_value(
    container: JsonbContainer<'_>,
    index: usize,
    base: usize,
    offset: u32,
) -> JsonbValue<'_> {
    let entry = container.child(index);
    let data = || {
        let start = base + offset as usize;
        &container.data[start..start + get_jsonb_length(container, index) as usize]
    };
    match entry & JENTRY_TYPEMASK {
        JENTRY_ISNULL => JsonbValue::Null,
        JENTRY_ISSTRING => JsonbValue::String(Cow::Borrowed(data())),
        JENTRY_ISNUMERIC => JsonbValue::Numeric(Cow::Borrowed(data())),
        JENTRY_ISBOOL_TRUE => JsonbValue::Bool(true),
        JENTRY_ISBOOL_FALSE => JsonbValue::Bool(false),
        JENTRY_ISCONTAINER => JsonbValue::Binary(JsonbContainer::new(data())),
        other => panic!("unknown jsonb entry type {other:#x}"),
    }
}

/// `findJsonbValueFromContainer`: the element of the array `container` that
/// is equal to the scalar `key`, or the value of the key `key` of the
/// object `container`. `flags` says which of the two kinds of container the
/// caller wants to search: `JB_FARRAY`, `JB_FOBJECT` or both.
///
/// The result is None when the container is not of a kind in `flags`, or
/// when it has no such element or key.
pub(in crate::functions) fn find_jsonb_value_from_container<'a>(
    container: JsonbContainer<'a>,
    flags: u32,
    key: &JsonbValue<'_>,
) -> Option<JsonbValue<'a>> {
    assert!(flags & !(JB_FARRAY | JB_FOBJECT) == 0);

    let count = container.size() as usize;
    // An empty array or object has nothing to find.
    if count == 0 {
        return None;
    }

    if flags & JB_FARRAY != 0 && container.is_array() {
        let base = container.data_proper();
        let mut offset = 0;
        for i in 0..count {
            let result = fill_jsonb_value(container, i, base, offset);
            if key.type_() == result.type_() && equals_jsonb_scalar_value(key, &result) {
                return Some(result);
            }
            jbe_advance_offset(&mut offset, container.child(i));
        }
    } else if flags & JB_FOBJECT != 0 && container.is_object() {
        // A key of an object is a string.
        return get_key_json_value_from_container(container, key.as_string());
    }

    None
}

/// `getKeyJsonValueFromContainer`: the value of the key `key_val` of the
/// object `container`, or None when the object does not have the key.
pub(in crate::functions) fn get_key_json_value_from_container<'a>(
    container: JsonbContainer<'a>,
    key_val: &[u8],
) -> Option<JsonbValue<'a>> {
    assert!(container.is_object());
    let count = container.size() as usize;

    // An empty object has nothing to find.
    if count == 0 {
        return None;
    }

    // A binary search of the keys, which are sorted. An object has two
    // children for each pair.
    let base = container.data_proper();
    let mut stop_low = 0;
    let mut stop_high = count;
    while stop_low < stop_high {
        let stop_middle = stop_low + (stop_high - stop_low) / 2;

        let start = base + get_jsonb_offset(container, stop_middle) as usize;
        let candidate =
            &container.data[start..start + get_jsonb_length(container, stop_middle) as usize];

        match length_compare_jsonb_string(candidate, key_val) {
            Ordering::Equal => {
                // The value of the key.
                let index = stop_middle + count;
                return Some(fill_jsonb_value(
                    container,
                    index,
                    base,
                    get_jsonb_offset(container, index),
                ));
            }
            Ordering::Less => stop_low = stop_middle + 1,
            Ordering::Greater => stop_high = stop_middle,
        }
    }

    None
}

/// `getIthJsonbValueFromContainer`: the element `i` of the array
/// `container`, or None when the array has fewer elements.
pub(in crate::functions) fn get_ith_jsonb_value_from_container(
    container: JsonbContainer<'_>,
    i: u32,
) -> Option<JsonbValue<'_>> {
    assert!(container.is_array(), "not a jsonb array");

    if i >= container.size() {
        return None;
    }
    let index = i as usize;
    Some(fill_jsonb_value(
        container,
        index,
        container.data_proper(),
        get_jsonb_offset(container, index),
    ))
}

/// One level of a [JsonbParseState]: an array or an object that is not
/// complete.
#[derive(Debug, Clone)]
pub(super) struct JsonbParseFrame<'a> {
    pub(super) cont_val: JsonbValue<'a>,
    /// The number of elements or pairs that PostgreSQL has memory for.
    size: usize,
    /// Whether two equal keys of the object are an error.
    pub(super) unique_keys: bool,
    /// Whether the object drops the pairs whose value is null.
    pub(super) skip_nulls: bool,
}

/// `JsonbParseState *`: the arrays and objects that are not complete while
/// a value is made, from the outermost to the innermost. A state with no
/// level is the NULL pointer of C.
#[derive(Debug, Clone, Default)]
pub(super) struct JsonbParseState<'a> {
    stack: Vec<JsonbParseFrame<'a>>,
}

impl<'a> JsonbParseState<'a> {
    /// Whether the state is the NULL pointer of C: no array or object is
    /// open.
    pub(super) fn is_null(&self) -> bool {
        self.stack.is_empty()
    }

    /// `*pstate`: the innermost array or object that is not complete.
    pub(super) fn top(&self) -> &JsonbParseFrame<'a> {
        self.stack.last().expect("an open array or object")
    }

    /// `*pstate`, to change it.
    pub(super) fn top_mut(&mut self) -> &mut JsonbParseFrame<'a> {
        self.stack.last_mut().expect("an open array or object")
    }
}

/// `pushJsonbValue`: adds the token `seq` to the value that `pstate` makes.
///
/// A token of a scalar has the scalar in `jbval`. `BeginArray` can have the
/// start of the array of one scalar ([JsonbValue::raw_scalar_array]). The
/// other tokens have None. A value that is an array, an object or a binary
/// value, for the tokens `Elem` and `Value`, is added part by part.
///
/// The result is the complete value when the token ends the outermost array
/// or object, and None for each other token. (PostgreSQL returns a pointer
/// to the array or object of the token. Its callers use only the pointer to
/// the complete value.)
pub(super) fn push_jsonb_value<'a>(
    pstate: &mut JsonbParseState<'a>,
    seq: JsonbIteratorToken,
    jbval: Option<JsonbValue<'a>>,
) -> Result<Option<JsonbValue<'a>>> {
    let is_value_token = seq == JsonbIteratorToken::Elem || seq == JsonbIteratorToken::Value;

    let container = match jbval {
        Some(mut jbval) if is_value_token => match &mut jbval {
            JsonbValue::Object { pairs, .. } => {
                push_jsonb_value(pstate, JsonbIteratorToken::BeginObject, None)?;
                for pair in std::mem::take(pairs) {
                    let JsonbPair { key, value, .. } = pair;
                    push_jsonb_value(pstate, JsonbIteratorToken::Key, Some(key))?;
                    push_jsonb_value(pstate, JsonbIteratorToken::Value, Some(value))?;
                }
                return push_jsonb_value(pstate, JsonbIteratorToken::EndObject, None);
            }
            JsonbValue::Array { elems, .. } => {
                push_jsonb_value(pstate, JsonbIteratorToken::BeginArray, None)?;
                for elem in std::mem::take(elems) {
                    push_jsonb_value(pstate, JsonbIteratorToken::Elem, Some(elem))?;
                }
                return push_jsonb_value(pstate, JsonbIteratorToken::EndArray, None);
            }
            JsonbValue::Binary(container) => *container,
            _ => return push_jsonb_value_scalar(pstate, seq, Some(jbval)),
        },
        jbval => return push_jsonb_value_scalar(pstate, seq, jbval),
    };

    // Unpack the binary value and add each part of it.
    let mut it = jsonb_iterator_init(container);
    let mut v = JsonbValue::Null;

    if container.is_scalar() && !pstate.is_null() {
        let tok = jsonb_iterator_next(&mut it, &mut v, true);
        assert!(tok == JsonbIteratorToken::BeginArray && v.raw_scalar());

        let tok = jsonb_iterator_next(&mut it, &mut v, true);
        assert!(tok == JsonbIteratorToken::Elem);

        let res = push_jsonb_value_scalar(pstate, seq, Some(std::mem::take(&mut v)))?;

        let tok = jsonb_iterator_next(&mut it, &mut v, true);
        assert!(tok == JsonbIteratorToken::EndArray && it.is_done());

        return Ok(res);
    }

    let mut res = None;
    loop {
        let tok = jsonb_iterator_next(&mut it, &mut v, false);
        if tok == JsonbIteratorToken::Done {
            break;
        }
        let with_value = tok < JsonbIteratorToken::BeginArray
            || (tok == JsonbIteratorToken::BeginArray && v.raw_scalar());
        res = push_jsonb_value_scalar(pstate, tok, with_value.then(|| std::mem::take(&mut v)))?;
    }
    Ok(res)
}

/// `pushJsonbValueScalar`: [push_jsonb_value] for a token whose value is a
/// scalar, the start of the array of one scalar, or nothing.
fn push_jsonb_value_scalar<'a>(
    pstate: &mut JsonbParseState<'a>,
    seq: JsonbIteratorToken,
    scalar_val: Option<JsonbValue<'a>>,
) -> Result<Option<JsonbValue<'a>>> {
    match seq {
        JsonbIteratorToken::BeginArray => {
            let raw_scalar = scalar_val.as_ref().is_some_and(JsonbValue::raw_scalar);
            assert!(scalar_val.is_none() || raw_scalar);
            // An array that has a count is the array of one scalar.
            let size = match &scalar_val {
                Some(scalar_val) if scalar_val.count() > 0 => scalar_val.count(),
                _ => 4,
            };
            pstate.stack.push(JsonbParseFrame {
                cont_val: JsonbValue::Array {
                    n_elems: 0,
                    elems: Vec::new(),
                    raw_scalar,
                },
                size,
                unique_keys: false,
                skip_nulls: false,
            });
        }
        JsonbIteratorToken::BeginObject => {
            assert!(scalar_val.is_none());
            pstate.stack.push(JsonbParseFrame {
                cont_val: JsonbValue::Object {
                    n_pairs: 0,
                    pairs: Vec::new(),
                },
                size: 4,
                unique_keys: false,
                skip_nulls: false,
            });
        }
        JsonbIteratorToken::Key => {
            let key = scalar_val.expect("a key");
            assert!(matches!(key, JsonbValue::String(_)));
            append_key(pstate.top_mut(), key)?;
        }
        JsonbIteratorToken::Value => {
            let value = scalar_val.expect("a value");
            assert!(value.is_scalar());
            append_value(pstate.top_mut(), value);
        }
        JsonbIteratorToken::Elem => {
            let elem = scalar_val.expect("an element");
            assert!(elem.is_scalar());
            append_element(pstate.top_mut(), elem)?;
        }
        JsonbIteratorToken::EndObject | JsonbIteratorToken::EndArray => {
            assert!(scalar_val.is_none());
            let mut frame = pstate.stack.pop().expect("an open array or object");
            if seq == JsonbIteratorToken::EndObject {
                let JsonbValue::Object { n_pairs, pairs } = &mut frame.cont_val else {
                    panic!("the end of an object ends an object");
                };
                uniqueify_jsonb_object(pairs, frame.unique_keys, frame.skip_nulls)?;
                *n_pairs = pairs.len();
            }
            let result = std::mem::take(&mut frame.cont_val);

            // The array or object is a value of the array or object around
            // it.
            let Some(parent) = pstate.stack.last_mut() else {
                return Ok(Some(result));
            };
            match parent.cont_val {
                JsonbValue::Array { .. } => append_element(parent, result)?,
                JsonbValue::Object { .. } => append_value(parent, result),
                _ => panic!("invalid jsonb container type"),
            }
        }
        JsonbIteratorToken::Done => {
            panic!("unrecognized jsonb sequential processing token")
        }
    }

    Ok(None)
}

/// `repalloc` of the elements or pairs of a level whose memory is full:
/// PostgreSQL makes the memory two times larger, and fails when that is
/// more than one allocation can have.
fn enlarge_frame(frame: &mut JsonbParseFrame<'_>, count: usize, element_size: usize) -> Result<()> {
    if count >= frame.size {
        frame.size *= 2;
        let request = element_size * frame.size;
        if request > MAX_ALLOC_SIZE {
            return Err(ereport(
                ERRCODE_INTERNAL_ERROR,
                format!("invalid memory alloc request size {request}"),
            ));
        }
    }
    Ok(())
}

/// `appendKey`: adds the key of a pair to the object of `frame`.
fn append_key<'a>(frame: &mut JsonbParseFrame<'a>, string: JsonbValue<'a>) -> Result<()> {
    let count = frame.cont_val.count();
    if count >= JSONB_MAX_PAIRS {
        return Err(ereport(
            ERRCODE_PROGRAM_LIMIT_EXCEEDED,
            format!("number of jsonb object pairs exceeds the maximum allowed ({JSONB_MAX_PAIRS})"),
        ));
    }
    enlarge_frame(frame, count, SIZEOF_JSONB_PAIR)?;

    let JsonbValue::Object { n_pairs, pairs } = &mut frame.cont_val else {
        panic!("a key is in an object");
    };
    // The value comes with the next token, which counts the pair.
    pairs.push(JsonbPair {
        key: string,
        value: JsonbValue::Null,
        order: *n_pairs as u32,
    });
    Ok(())
}

/// `appendValue`: adds the value of the pair whose key is the last key of
/// the object of `frame`.
fn append_value<'a>(frame: &mut JsonbParseFrame<'a>, scalar_val: JsonbValue<'a>) {
    let JsonbValue::Object { n_pairs, pairs } = &mut frame.cont_val else {
        panic!("a value of a pair is in an object");
    };
    pairs[*n_pairs].value = scalar_val;
    *n_pairs += 1;
}

/// `appendElement`: adds an element to the array of `frame`.
fn append_element<'a>(frame: &mut JsonbParseFrame<'a>, scalar_val: JsonbValue<'a>) -> Result<()> {
    let count = frame.cont_val.count();
    if count >= JSONB_MAX_ELEMS {
        return Err(ereport(
            ERRCODE_PROGRAM_LIMIT_EXCEEDED,
            format!(
                "number of jsonb array elements exceeds the maximum allowed ({JSONB_MAX_ELEMS})"
            ),
        ));
    }
    enlarge_frame(frame, count, SIZEOF_JSONB_VALUE)?;

    let JsonbValue::Array { n_elems, elems, .. } = &mut frame.cont_val else {
        panic!("an element is in an array");
    };
    elems.push(scalar_val);
    *n_elems += 1;
    Ok(())
}

/// `JsonbDeepContains`: whether the container that `val` is at the start of
/// contains the container that `m_contained` is at the start of.
///
/// An object contains an object when it has each pair of that object, where
/// a value that is a container contains the value of the other pair. An
/// array contains an array when it has each element of that array, where an
/// element that is a container is contained in some element.
pub(in crate::functions) fn jsonb_deep_contains<'a>(
    val: &mut JsonbIterator<'a>,
    m_contained: &mut JsonbIterator<'a>,
) -> Result<bool> {
    let mut vval = JsonbValue::Null;
    let mut vcontained = JsonbValue::Null;

    // This function calls itself for each level of the value.
    let _depth = check_stack_depth()?;

    let rval = jsonb_iterator_next(val, &mut vval, false);
    let mut rcont = jsonb_iterator_next(m_contained, &mut vcontained, false);

    if rval != rcont {
        // Two containers of different kinds at this level.
        assert!(rval == JsonbIteratorToken::BeginObject || rval == JsonbIteratorToken::BeginArray);
        assert!(
            rcont == JsonbIteratorToken::BeginObject || rcont == JsonbIteratorToken::BeginArray
        );
        Ok(false)
    } else if rcont == JsonbIteratorToken::BeginObject {
        // An object with fewer pairs cannot contain the other object,
        // because the keys of an object are different.
        if vval.count() < vcontained.count() {
            return Ok(false);
        }

        // Each pair of the object on the right.
        loop {
            rcont = jsonb_iterator_next(m_contained, &mut vcontained, false);

            // Each pair of the object on the right was found.
            if rcont == JsonbIteratorToken::EndObject {
                return Ok(true);
            }
            assert!(rcont == JsonbIteratorToken::Key);

            // Find the value of the key on the left.
            let Some(lhs_val) =
                get_key_json_value_from_container(val.container(), vcontained.as_string())
            else {
                return Ok(false);
            };

            // The key is there. Compare the two values.
            rcont = jsonb_iterator_next(m_contained, &mut vcontained, true);
            assert!(rcont == JsonbIteratorToken::Value);

            if lhs_val.type_() != vcontained.type_() {
                return Ok(false);
            } else if lhs_val.is_scalar() {
                if !equals_jsonb_scalar_value(&lhs_val, &vcontained) {
                    return Ok(false);
                }
            } else {
                // Two containers: the one on the left must contain the one
                // on the right.
                let (JsonbValue::Binary(lhs), JsonbValue::Binary(contained)) =
                    (&lhs_val, &vcontained)
                else {
                    panic!("a container in a container is binary");
                };
                let mut nestval = jsonb_iterator_init(*lhs);
                let mut nest_contained = jsonb_iterator_init(*contained);
                if !jsonb_deep_contains(&mut nestval, &mut nest_contained)? {
                    return Ok(false);
                }
            }
        }
    } else if rcont == JsonbIteratorToken::BeginArray {
        let mut lhs_conts: Option<Vec<JsonbContainer<'a>>> = None;
        let n_lhs_elems = vval.count();

        // The array of one scalar at the top level can contain such an
        // array, and an array can contain it, but it cannot contain an
        // array.
        if vval.raw_scalar() && !vcontained.raw_scalar() {
            return Ok(false);
        }

        // Each element of the array on the right.
        loop {
            rcont = jsonb_iterator_next(m_contained, &mut vcontained, true);

            // Each element of the array on the right was found.
            if rcont == JsonbIteratorToken::EndArray {
                return Ok(true);
            }
            assert!(rcont == JsonbIteratorToken::Elem);

            if vcontained.is_scalar() {
                if find_jsonb_value_from_container(val.container(), JB_FARRAY, &vcontained)
                    .is_none()
                {
                    return Ok(false);
                }
            } else {
                // At the first container on the right, collect the
                // containers on the left.
                let lhs_conts = match &mut lhs_conts {
                    Some(lhs_conts) => lhs_conts,
                    None => {
                        let mut conts = Vec::new();
                        for _ in 0..n_lhs_elems {
                            let rval = jsonb_iterator_next(val, &mut vval, true);
                            assert!(rval == JsonbIteratorToken::Elem);
                            if let JsonbValue::Binary(container) = vval {
                                conts.push(container);
                            }
                        }
                        // No container on the left.
                        if conts.is_empty() {
                            return Ok(false);
                        }
                        lhs_conts.insert(conts)
                    }
                };
                let JsonbValue::Binary(contained) = vcontained else {
                    panic!("a container in a container is binary");
                };

                // The container on the right must be contained in some
                // container on the left. This is quadratic, as in
                // PostgreSQL.
                let mut contains = false;
                for lhs in lhs_conts.iter() {
                    let mut nestval = jsonb_iterator_init(*lhs);
                    let mut nest_contained = jsonb_iterator_init(contained);
                    if jsonb_deep_contains(&mut nestval, &mut nest_contained)? {
                        contains = true;
                        break;
                    }
                }
                if !contains {
                    return Ok(false);
                }
            }
        }
    } else {
        panic!("invalid jsonb container type");
    }
}

thread_local! {
    /// Two `numeric` datums whose memory the functions below use again for
    /// each number that they read from a container.
    // FIXME(pg-numeric-form): `numeric.rs` reads a numeric from a datum
    // only, so a number in a container is copied to a datum first. A
    // function of `numeric.rs` that reads a numeric from bytes replaces
    // the copies.
    static NUMERIC_SCRATCH: RefCell<[Value; 2]> = const { RefCell::new([Value::Null, Value::Null]) };
}

/// Copies the bytes of a numeric to `slot`, in the memory that the slot
/// has.
fn set_numeric(slot: &mut Value, bytes: &[u8]) {
    match slot {
        Value::Blob(blob) => {
            blob.clear();
            blob.extend_from_slice(bytes);
        }
        _ => *slot = crate::functions::datum::blob(bytes.to_vec()),
    }
}

/// Calls `f` with a `numeric` datum that has the bytes `bytes` of a number
/// of a [JsonbValue]. `f` does not call this function.
pub(super) fn with_numeric_datum<R>(bytes: &[u8], f: impl FnOnce(&Value) -> R) -> R {
    NUMERIC_SCRATCH.with_borrow_mut(|scratch| {
        set_numeric(&mut scratch[0], bytes);
        f(&scratch[0])
    })
}

/// `numeric_out` of the number of a [JsonbValue].
pub(in crate::functions) fn numeric_text(bytes: &[u8]) -> String {
    with_numeric_datum(bytes, |datum| numeric_out_internal(get_numeric(datum)))
}

/// `numeric_cmp` of the numbers of two [JsonbValue]s.
fn compare_numerics(a: &[u8], b: &[u8]) -> Ordering {
    // Two numerics with the same bytes are equal.
    if a == b {
        return Ordering::Equal;
    }
    NUMERIC_SCRATCH.with_borrow_mut(|scratch| {
        let [first, second] = scratch;
        set_numeric(first, a);
        set_numeric(second, b);
        cmp_numerics(get_numeric(first), get_numeric(second)).cmp(&0)
    })
}

/// The pg_proc rows of `hash_numeric` and `hash_numeric_extended`.
const F_HASH_NUMERIC: u32 = 432;
const F_HASH_NUMERIC_EXTENDED: u32 = 780;

/// `JsonbHashScalarValue`: mixes the hash of a scalar into `hash`.
pub(in crate::functions) fn jsonb_hash_scalar_value(
    call: &Call<'_>,
    scalar_val: &JsonbValue<'_>,
    hash: &mut u32,
) -> Result<()> {
    let tmp = match scalar_val {
        JsonbValue::Null => 0x01,
        JsonbValue::String(bytes) => hash_bytes(bytes),
        // Two equal numerics have the same hash.
        JsonbValue::Numeric(bytes) => with_numeric_datum(bytes, |datum| {
            call.oid_function_call(F_HASH_NUMERIC, 0, std::slice::from_ref(datum))
        })?
        .as_int()
        .expect("a hash is an int4") as u32,
        JsonbValue::Bool(value) => {
            if *value {
                0x02
            } else {
                0x04
            }
        }
        _ => panic!("invalid jsonb scalar type"),
    };

    // The hash of the keys, values and elements before this one, turned one
    // bit to the left, and the hash of this one.
    *hash = hash.rotate_left(1);
    *hash ^= tmp;
    Ok(())
}

/// `JsonbHashScalarValueExtended`: [jsonb_hash_scalar_value] for a hash of
/// 64 bits with a seed.
pub(in crate::functions) fn jsonb_hash_scalar_value_extended(
    call: &Call<'_>,
    scalar_val: &JsonbValue<'_>,
    hash: &mut u64,
    seed: u64,
) -> Result<()> {
    let tmp = match scalar_val {
        JsonbValue::Null => seed.wrapping_add(0x01),
        JsonbValue::String(bytes) => hash_bytes_extended(bytes, seed),
        JsonbValue::Numeric(bytes) => with_numeric_datum(bytes, |datum| {
            let seed = Value::from_i64(seed as i64);
            call.oid_function_call(F_HASH_NUMERIC_EXTENDED, 0, &[datum.clone(), seed])
        })?
        .as_int()
        .expect("a hash is an int8") as u64,
        JsonbValue::Bool(value) => {
            if seed != 0 {
                // `hashcharextended` of the bool.
                hash_bytes_uint32_extended(u32::from(*value), seed)
            } else if *value {
                0x02
            } else {
                0x04
            }
        }
        _ => panic!("invalid jsonb scalar type"),
    };

    // `ROTATE_HIGH_AND_LOW_32BITS`: each half turned one bit to the left.
    *hash = ((*hash << 1) & 0xfffffffe_fffffffe) | ((*hash >> 31) & 0x00000001_00000001);
    *hash ^= tmp;
    Ok(())
}

/// `equalsJsonbScalarValue`: whether two scalars of the same type are
/// equal.
fn equals_jsonb_scalar_value(a: &JsonbValue<'_>, b: &JsonbValue<'_>) -> bool {
    match (a, b) {
        (JsonbValue::Null, JsonbValue::Null) => true,
        (JsonbValue::String(a), JsonbValue::String(b)) => length_compare_jsonb_string(a, b).is_eq(),
        (JsonbValue::Numeric(a), JsonbValue::Numeric(b)) => compare_numerics(a, b).is_eq(),
        (JsonbValue::Bool(a), JsonbValue::Bool(b)) => a == b,
        _ => panic!("jsonb scalar type mismatch"),
    }
}

/// `compareJsonbScalarValue`: the order of two scalars of the same type.
/// The order of two strings is the order of the collation of the database,
/// which a B-tree index expects.
fn compare_jsonb_scalar_value(a: &JsonbValue<'_>, b: &JsonbValue<'_>) -> Result<Ordering> {
    Ok(match (a, b) {
        (JsonbValue::Null, JsonbValue::Null) => Ordering::Equal,
        (JsonbValue::String(a), JsonbValue::String(b)) => varstr_cmp(a, b, DEFAULT_COLLATION_OID)?,
        (JsonbValue::Numeric(a), JsonbValue::Numeric(b)) => compare_numerics(a, b),
        (JsonbValue::Bool(a), JsonbValue::Bool(b)) => a.cmp(b),
        _ => panic!("jsonb scalar type mismatch"),
    })
}

/// `compareJsonbContainers`: the order of two stored values, for the B-tree
/// operator class. The result is less than, equal to or greater than zero.
pub(in crate::functions) fn compare_jsonb_containers(
    a: JsonbContainer<'_>,
    b: JsonbContainer<'_>,
) -> Result<i32> {
    let mut ita = jsonb_iterator_init(a);
    let mut itb = jsonb_iterator_init(b);
    let mut va = JsonbValue::Null;
    let mut vb = JsonbValue::Null;
    let mut res = 0;

    while res == 0 {
        let ra = jsonb_iterator_next(&mut ita, &mut va, false);
        let rb = jsonb_iterator_next(&mut itb, &mut vb, false);

        if ra == rb {
            if ra == JsonbIteratorToken::Done {
                // Equal.
                break;
            }

            if ra == JsonbIteratorToken::EndArray || ra == JsonbIteratorToken::EndObject {
                // The two arrays or objects were compared at their start.
                continue;
            }

            if va.type_() == vb.type_() {
                match va.type_() {
                    JbvType::String | JbvType::Null | JbvType::Numeric | JbvType::Bool => {
                        res = compare_jsonb_scalar_value(&va, &vb)? as i32;
                    }
                    JbvType::Array => {
                        // The array of one scalar at the top level is a
                        // scalar here: it is less than an array.
                        if va.raw_scalar() != vb.raw_scalar() {
                            res = if va.raw_scalar() { -1 } else { 1 };
                        }

                        // PostgreSQL has no `else` here, and cannot change
                        // the order now. So an empty array at the top level
                        // is less than null.
                        if va.count() != vb.count() {
                            res = if va.count() > vb.count() { 1 } else { -1 };
                        }
                    }
                    JbvType::Object => {
                        if va.count() != vb.count() {
                            res = if va.count() > vb.count() { 1 } else { -1 };
                        }
                    }
                    JbvType::Binary => panic!("unexpected jbvBinary value"),
                }
            } else {
                // The order of the types.
                res = if va.type_() > vb.type_() { 1 } else { -1 };
            }
        } else {
            // Two containers of different kinds, or a container and a
            // scalar. Two containers of one kind with different counts were
            // found unequal at their start, so no token here is the end of
            // an array or of an object.
            assert!(ra != JsonbIteratorToken::EndArray && ra != JsonbIteratorToken::EndObject);
            assert!(rb != JsonbIteratorToken::EndArray && rb != JsonbIteratorToken::EndObject);
            assert!(va.type_() != vb.type_());
            assert!(va.type_() != JbvType::Binary && vb.type_() != JbvType::Binary);
            // The order of the types.
            res = if va.type_() > vb.type_() { 1 } else { -1 };
        }
    }

    Ok(res)
}

/// `JsonbValueToJsonb`: the stored form of a value, as the bytes of a
/// `jsonb` datum.
pub(in crate::functions) fn jsonb_value_to_jsonb(val: &JsonbValue<'_>) -> Result<Vec<u8>> {
    match val {
        JsonbValue::Binary(container) => Ok(container.as_bytes().to_vec()),
        JsonbValue::Array { .. } | JsonbValue::Object { .. } => convert_to_jsonb(val),
        scalar => {
            // A scalar at the top level is in an array of one element.
            let mut buffer = Vec::new();
            let depth = check_stack_depth()?;
            convert_jsonb_array(&mut buffer, std::slice::from_ref(scalar), true, 0, &depth)?;
            Ok(buffer)
        }
    }
}

/// `convertToJsonb`: the stored form of an array or of an object.
fn convert_to_jsonb(val: &JsonbValue<'_>) -> Result<Vec<u8>> {
    // The value does not have the stored form already.
    assert!(val.type_() != JbvType::Binary);

    let mut buffer = Vec::new();
    // The `JEntry` of the outermost value is not stored. The header of the
    // outermost container says what the value is.
    let depth = check_stack_depth()?;
    convert_jsonb_value(&mut buffer, val, 0, &depth)?;
    Ok(buffer)
}

/// The stored form of the object whose pairs are `pairs`, with the keys
/// sorted and unique: `pushJsonbValue` with `WJB_END_OBJECT` on a copy of
/// the level of the object, then `JsonbValueToJsonb`. The final function of
/// an aggregate calls it, because it must not change the state.
pub(super) fn convert_open_object(frame: &JsonbParseFrame<'_>) -> Result<Vec<u8>> {
    let JsonbValue::Object { pairs, .. } = &frame.cont_val else {
        panic!("the state of the aggregate is an object");
    };
    let mut pairs: Vec<&JsonbPair<'_>> = pairs.iter().collect();
    uniqueify_jsonb_object(&mut pairs, frame.unique_keys, frame.skip_nulls)?;
    let mut buffer = Vec::new();
    let depth = check_stack_depth()?;
    convert_jsonb_object(&mut buffer, &pairs, 0, &depth)?;
    Ok(buffer)
}

/// The stored form of the array of `frame` with its end: `pushJsonbValue`
/// with `WJB_END_ARRAY` on a copy of the level of the array, then
/// `JsonbValueToJsonb`. The final function of an aggregate calls it,
/// because it must not change the state.
pub(super) fn convert_open_array(frame: &JsonbParseFrame<'_>) -> Result<Vec<u8>> {
    let JsonbValue::Array {
        elems, raw_scalar, ..
    } = &frame.cont_val
    else {
        panic!("the state of the aggregate is an array");
    };
    let mut buffer = Vec::new();
    let depth = check_stack_depth()?;
    convert_jsonb_array(&mut buffer, elems, *raw_scalar, 0, &depth)?;
    Ok(buffer)
}

/// The text of a string of a [JsonbValue].
pub(in crate::functions) fn jsonb_str(bytes: &[u8]) -> &str {
    std::str::from_utf8(bytes).expect("a string of a jsonb is UTF8")
}

/// `convertJsonbValue`: adds the data of `val` to `buffer`. The result is
/// the `JEntry` of the value, with the length of the data. A caller that
/// stores an end offset for the value changes it.
fn convert_jsonb_value(
    buffer: &mut Vec<u8>,
    val: &JsonbValue<'_>,
    level: i32,
    depth: &StackDepthGuard,
) -> Result<JEntry> {
    // This function calls itself for each level of the value.
    depth.check()?;

    match val {
        JsonbValue::Array {
            elems, raw_scalar, ..
        } => convert_jsonb_array(buffer, elems, *raw_scalar, level, depth),
        JsonbValue::Object { pairs, .. } => convert_jsonb_object(buffer, pairs, level, depth),
        // A value of a value that is converted does not have the stored
        // form.
        JsonbValue::Binary(_) => panic!("unknown type of jsonb container to convert"),
        scalar => Ok(convert_jsonb_scalar(buffer, scalar)),
    }
}

/// Writes `meta` at `jentry_offset` of `buffer`: `copyToBuffer`.
fn copy_jentry(buffer: &mut [u8], jentry_offset: usize, meta: JEntry) {
    buffer[jentry_offset..jentry_offset + 4].copy_from_slice(&meta.to_le_bytes());
}

fn convert_jsonb_array(
    buffer: &mut Vec<u8>,
    elems: &[JsonbValue<'_>],
    raw_scalar: bool,
    level: i32,
    depth: &StackDepthGuard,
) -> Result<JEntry> {
    let too_large = || {
        ereport(
            ERRCODE_PROGRAM_LIMIT_EXCEEDED,
            format!(
                "total size of jsonb array elements exceeds the maximum of {JENTRY_OFFLENMASK} bytes"
            ),
        )
    };
    let n_elems = elems.len();

    // Where the array starts in the buffer.
    let base_offset = buffer.len();

    // The header of the container.
    let mut containerhead = n_elems as u32 | JB_FARRAY;
    if raw_scalar {
        assert!(n_elems == 1 && level == 0);
        containerhead |= JB_FSCALAR;
    }
    buffer.extend_from_slice(&containerhead.to_le_bytes());

    // The place of the `JEntry` of each element.
    let mut jentry_offset = buffer.len();
    buffer.resize(buffer.len() + 4 * n_elems, 0);

    let mut totallen: usize = 0;
    for (i, elem) in elems.iter().enumerate() {
        // The data of the element goes to the end of the buffer.
        let mut meta = convert_jsonb_value(buffer, elem, level + 1, depth)?;

        totallen += jbe_offlenfld(meta) as usize;

        // The data of all the elements must fit in the length of a
        // `JEntry`.
        if totallen > JENTRY_OFFLENMASK as usize {
            return Err(too_large());
        }

        // An end offset in place of a length, for each
        // `JB_OFFSET_STRIDE`th element.
        if i % JB_OFFSET_STRIDE == 0 {
            meta = (meta & JENTRY_TYPEMASK) | totallen as u32 | JENTRY_HAS_OFF;
        }

        copy_jentry(buffer, jentry_offset, meta);
        jentry_offset += 4;
    }

    // The length of all that this function added, with the header and the
    // entries.
    let totallen = buffer.len() - base_offset;
    if totallen > JENTRY_OFFLENMASK as usize {
        return Err(too_large());
    }

    Ok(JENTRY_ISCONTAINER | totallen as u32)
}

fn convert_jsonb_object<'a, P: AsRef<JsonbPair<'a>>>(
    buffer: &mut Vec<u8>,
    pairs: &[P],
    level: i32,
    depth: &StackDepthGuard,
) -> Result<JEntry>
where
    'a: 'a,
{
    let too_large = || {
        ereport(
            ERRCODE_PROGRAM_LIMIT_EXCEEDED,
            format!(
                "total size of jsonb object elements exceeds the maximum of {JENTRY_OFFLENMASK} bytes"
            ),
        )
    };
    let n_pairs = pairs.len();

    // Where the object starts in the buffer.
    let base_offset = buffer.len();

    // The header of the container.
    let containerheader = n_pairs as u32 | JB_FOBJECT;
    buffer.extend_from_slice(&containerheader.to_le_bytes());

    // The place of the `JEntry` of each key and of each value.
    let mut jentry_offset = buffer.len();
    buffer.resize(buffer.len() + 4 * n_pairs * 2, 0);

    // First all the keys, then all the values: that is their order in the
    // stored form.
    let mut totallen: usize = 0;
    for (i, pair) in pairs.iter().enumerate() {
        let mut meta = convert_jsonb_scalar(buffer, &pair.as_ref().key);

        totallen += jbe_offlenfld(meta) as usize;
        if totallen > JENTRY_OFFLENMASK as usize {
            return Err(too_large());
        }

        if i % JB_OFFSET_STRIDE == 0 {
            meta = (meta & JENTRY_TYPEMASK) | totallen as u32 | JENTRY_HAS_OFF;
        }

        copy_jentry(buffer, jentry_offset, meta);
        jentry_offset += 4;
    }
    for (i, pair) in pairs.iter().enumerate() {
        let mut meta = convert_jsonb_value(buffer, &pair.as_ref().value, level + 1, depth)?;

        totallen += jbe_offlenfld(meta) as usize;
        if totallen > JENTRY_OFFLENMASK as usize {
            return Err(too_large());
        }

        if (i + n_pairs) % JB_OFFSET_STRIDE == 0 {
            meta = (meta & JENTRY_TYPEMASK) | totallen as u32 | JENTRY_HAS_OFF;
        }

        copy_jentry(buffer, jentry_offset, meta);
        jentry_offset += 4;
    }

    // The length of all that this function added, with the header and the
    // entries.
    let totallen = buffer.len() - base_offset;
    if totallen > JENTRY_OFFLENMASK as usize {
        return Err(too_large());
    }

    Ok(JENTRY_ISCONTAINER | totallen as u32)
}

/// `convertJsonbScalar`: adds the data of a scalar to `buffer`. The result
/// is the `JEntry` of the scalar.
fn convert_jsonb_scalar(buffer: &mut Vec<u8>, scalar_val: &JsonbValue<'_>) -> JEntry {
    match scalar_val {
        JsonbValue::Null => JENTRY_ISNULL,
        JsonbValue::String(bytes) => {
            buffer.extend_from_slice(bytes);
            JENTRY_ISSTRING | bytes.len() as u32
        }
        JsonbValue::Numeric(bytes) => {
            buffer.extend_from_slice(bytes);
            JENTRY_ISNUMERIC | bytes.len() as u32
        }
        JsonbValue::Bool(true) => JENTRY_ISBOOL_TRUE,
        JsonbValue::Bool(false) => JENTRY_ISBOOL_FALSE,
        _ => panic!("invalid jsonb scalar type"),
    }
}

/// `lengthCompareJsonbString`: the order of the keys of a stored object. A
/// shorter string is less. Two strings of one length are in the order of
/// their bytes. A binary search of the keys uses this order.
fn length_compare_jsonb_string(val1: &[u8], val2: &[u8]) -> Ordering {
    val1.len().cmp(&val2.len()).then_with(|| val1.cmp(val2))
}

/// `uniqueifyJsonbObject`: sorts the pairs of an object by key and keeps
/// one pair for each key: the last one of the input.
///
/// With `unique_keys`, two pairs with one key are an error. With
/// `skip_nulls`, a pair whose value is null is removed.
fn uniqueify_jsonb_object<'a, P: AsRef<JsonbPair<'a>>>(
    pairs: &mut Vec<P>,
    unique_keys: bool,
    skip_nulls: bool,
) -> Result<()>
where
    'a: 'a,
{
    fn key<'p, 'a: 'p, P: AsRef<JsonbPair<'a>>>(pair: &'p P) -> &'p [u8] {
        pair.as_ref().key.as_string()
    }
    let is_null = |pair: &P| matches!(pair.as_ref().value, JsonbValue::Null);
    let mut has_non_uniq = false;

    if pairs.len() > 1 {
        // `lengthCompareJsonbPair`: two pairs with one key are in the
        // inverse of their order in the input, so that the step below keeps
        // the last one.
        pairs.sort_by(|a, b| {
            length_compare_jsonb_string(key(a), key(b)).then_with(|| {
                has_non_uniq = true;
                b.as_ref().order.cmp(&a.as_ref().order)
            })
        });
    }

    if has_non_uniq && unique_keys {
        return Err(ereport(
            ERRCODE_DUPLICATE_JSON_OBJECT_KEY_VALUE,
            "duplicate JSON object key value",
        ));
    }

    if has_non_uniq || skip_nulls {
        // With `skip_nulls`, remove the pairs at the start whose value is
        // null.
        let start = if skip_nulls {
            pairs
                .iter()
                .position(|pair| !is_null(pair))
                .unwrap_or(pairs.len())
        } else {
            0
        };

        if start < pairs.len() {
            // `res` is the last pair that is kept.
            let mut res = start;
            for ptr in start + 1..pairs.len() {
                // Do not keep a pair with the key of the pair before it, or
                // with a null value.
                if length_compare_jsonb_string(key(&pairs[ptr]), key(&pairs[res])).is_ne()
                    && (!skip_nulls || !is_null(&pairs[ptr]))
                {
                    res += 1;
                    if ptr != res {
                        pairs.swap(res, ptr);
                    }
                }
            }
            pairs.truncate(res + 1);
        }
        pairs.drain(..start);
    }
    Ok(())
}
