//! The value that tursopg must store, made from the bytes of PostgreSQL. This is the list of
//! differences in the documentation of `functions/datum.rs`, as code.

use std::fmt;

use turso_core::{Numeric, Value};

use super::server::Types;

/// A stored value of tursopg. A float is its bits, so that -0 and 0 are different.
#[derive(Debug, PartialEq)]
pub(super) enum Stored {
    Null,
    Integer(i64),
    Float(u64),
    Text(String),
    Blob(Vec<u8>),
}

impl Stored {
    /// The value as a record has it: there is one NaN. A NaN in an array or a point keeps its
    /// bits.
    pub(super) fn in_a_record(self) -> Stored {
        match self {
            Stored::Float(bits) if f64::from_bits(bits).is_nan() => {
                Stored::Float(f64::NAN.to_bits())
            }
            other => other,
        }
    }
}

impl fmt::Display for Stored {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Stored::Blob(blob) => f.write_str(&hex::encode(blob)),
            Stored::Float(bits) => write!(f, "Float({:?}, {bits:#018x})", f64::from_bits(*bits)),
            other => write!(f, "{other:?}"),
        }
    }
}

pub(super) fn stored(value: &Value) -> Stored {
    match value {
        Value::Null => Stored::Null,
        Value::Numeric(Numeric::Integer(integer)) => Stored::Integer(*integer),
        Value::Numeric(Numeric::Float(float)) => Stored::Float(f64::from(*float).to_bits()),
        Value::Text(text) => Stored::Text(text.as_str().to_string()),
        Value::Blob(blob) => Stored::Blob(blob.to_vec()),
    }
}

/// The value that tursopg must make from the binary form of a value. `bytes` and `oid` are as for
/// [as_tursopg_stores].
pub(super) fn as_tursopg_receives(bytes: &[u8], oid: u32, types: &Types) -> Stored {
    if !types.of(oid).is_array_type {
        return as_tursopg_stores(bytes, oid, types);
    }
    // PostgreSQL can store a null bitmap with no NULL. `array_recv` leaves it out.
    let mut array = Array::from_postgres(bytes, types);
    array.has_bitmap = array.elements.contains(&Stored::Null);
    Stored::Blob(array.as_tursopg_stores(types))
}

/// The value that tursopg must store for the value of the type `oid` that has the bytes `bytes`,
/// without a varlena header, in PostgreSQL.
pub(super) fn as_tursopg_stores(bytes: &[u8], oid: u32, types: &Types) -> Stored {
    let stored_type = types.of(oid);
    if stored_type.is_array_type {
        return Stored::Blob(Array::from_postgres(bytes, types).as_tursopg_stores(types));
    }
    if stored_type.is_enum {
        return Stored::Integer(i64::from(types.our_oid(u32_at(bytes, 0))));
    }
    let unsigned = || {
        let mut eight = [0; 8];
        eight[..bytes.len()].copy_from_slice(bytes);
        i64::from_le_bytes(eight)
    };
    match stored_type.base.as_str() {
        "bool" | "char" | "oid" | "xid" | "cid" | "xid8" | "pg_lsn" => Stored::Integer(unsigned()),
        name if name.starts_with("reg") => Stored::Integer(unsigned()),
        "int2" | "int4" | "int8" | "date" | "time" | "timestamp" | "timestamptz" | "money" => {
            // The shifts extend the sign.
            let unused_bits = 64 - 8 * bytes.len() as u32;
            Stored::Integer(unsigned() << unused_bits >> unused_bits)
        }
        "float4" => {
            let float = f32::from_le_bytes(bytes.try_into().unwrap());
            Stored::Float(f64::from(float).to_bits())
        }
        "float8" => Stored::Float(unsigned() as u64),
        "text" | "varchar" | "bpchar" | "json" | "refcursor" => text(bytes),
        "name" => {
            let length = bytes.iter().position(|byte| *byte == 0).unwrap();
            text(&bytes[..length])
        }
        "jsonb" => Stored::Blob(jsonb_container(bytes)),
        // The same bytes.
        _ => Stored::Blob(bytes.to_vec()),
    }
}

fn text(bytes: &[u8]) -> Stored {
    Stored::Text(String::from_utf8(bytes.to_vec()).unwrap())
}

/// The width in bytes of each form of integers in an array, and whether it has negative integers.
/// The first one is form 1.
const INTEGER_FORMS: [(usize, bool); 7] = [
    (1, true),
    (1, false),
    (2, true),
    (2, false),
    (4, true),
    (4, false),
    (8, true),
];

// The other forms of an array.
const NO_ELEMENTS: u8 = 0;
const FLOAT4: u8 = 8;
const FLOAT8: u8 = 9;
const TEXTS: u8 = 10;
const BLOBS: u8 = 11;
const BLOBS_OF_ONE_LENGTH: u8 = 12;

struct Array {
    /// The oid in PostgreSQL of the type of the elements.
    elemtype: u32,
    /// The length of each dimension and then the lower bound of each, 4 bytes for each number.
    dimensions: Vec<u8>,
    /// Whether there is a null bitmap. It can have no NULL.
    has_bitmap: bool,
    /// The elements as tursopg stores them.
    elements: Vec<Stored>,
}

impl Array {
    /// Reads an `ArrayType` without its varlena header.
    fn from_postgres(bytes: &[u8], types: &Types) -> Array {
        const VARHDRSZ: usize = 4;
        let ndim = u32_at(bytes, 0) as usize;
        let dataoffset = u32_at(bytes, 4) as usize;
        let elemtype = u32_at(bytes, 8);
        let element_type = types.of(elemtype);
        let (dimensions, after_dimensions) = bytes[12..].split_at(8 * ndim);
        let nitems = match ndim {
            0 => 0,
            _ => (0..ndim)
                .map(|i| u32_at(dimensions, 4 * i) as usize)
                .product(),
        };
        let has_bitmap = dataoffset != 0;
        let is_null = |i: usize| has_bitmap && after_dimensions[i / 8] & (1 << (i % 8)) == 0;

        // Offsets in PostgreSQL's bytes count the varlena header.
        let mut at = if has_bitmap {
            dataoffset
        } else {
            (VARHDRSZ + 12 + 8 * ndim).next_multiple_of(8)
        };
        let mut elements = Vec::new();
        for i in 0..nitems {
            if is_null(i) {
                elements.push(Stored::Null);
                continue;
            }
            at = at.next_multiple_of(element_type.typalign);
            let element = &bytes[at - VARHDRSZ..];
            let (header, size) = match element_type.typlen {
                -1 => (VARHDRSZ, (u32_at(element, 0) >> 2) as usize),
                typlen => (0, typlen as usize),
            };
            elements.push(as_tursopg_stores(&element[header..size], elemtype, types));
            at += size;
        }
        Array {
            elemtype,
            dimensions: dimensions.to_vec(),
            has_bitmap,
            elements,
        }
    }

    /// The layout in the documentation of `functions/arrayfuncs.rs`.
    fn as_tursopg_stores(&self, types: &Types) -> Vec<u8> {
        let form = self.form();
        let ndim = (self.dimensions.len() / 8) as u8;
        let mut bytes = vec![form, ndim | if self.has_bitmap { 0x80 } else { 0 }];
        bytes.extend(types.our_oid(self.elemtype).to_le_bytes());
        bytes.extend(&self.dimensions);
        if self.has_bitmap {
            bytes.extend(self.bitmap());
        }

        let mut data = Vec::new();
        let mut ends = Vec::new();
        for element in self.not_null() {
            match element {
                Stored::Null => unreachable!(),
                Stored::Integer(integer) => {
                    let (width, _) = INTEGER_FORMS[usize::from(form) - 1];
                    data.extend(&integer.to_le_bytes()[..width]);
                }
                Stored::Float(bits) if form == FLOAT4 => {
                    data.extend((f64::from_bits(*bits) as f32).to_le_bytes());
                }
                Stored::Float(bits) => data.extend(bits.to_le_bytes()),
                Stored::Text(text) => data.extend(text.as_bytes()),
                Stored::Blob(blob) => data.extend(blob),
            }
            ends.push(data.len() as u32);
        }
        match form {
            TEXTS | BLOBS => bytes.extend(ends.iter().flat_map(|end| end.to_le_bytes())),
            // The end of the first element is the length of each.
            BLOBS_OF_ONE_LENGTH => bytes.extend(ends[0].to_le_bytes()),
            _ => {}
        }
        bytes.extend(data);
        bytes
    }

    /// The first byte of the layout: how the elements are stored.
    fn form(&self) -> u8 {
        let Some(first) = self.not_null().next() else {
            return NO_ELEMENTS;
        };
        match first {
            Stored::Null => unreachable!(),
            Stored::Integer(_) => {
                let smallest = INTEGER_FORMS.iter().position(|(width, signed)| {
                    let count = 1i128 << (8 * width);
                    let lowest = if *signed { -count / 2 } else { 0 };
                    self.not_null().all(|element| match element {
                        Stored::Integer(integer) => {
                            (lowest..lowest + count).contains(&i128::from(*integer))
                        }
                        other => panic!("{other} is not an integer"),
                    })
                });
                1 + smallest.expect("the last form holds each integer") as u8
            }
            Stored::Float(_) => {
                let all_float4 = self.not_null().all(|element| match element {
                    Stored::Float(bits) => {
                        let float4 = f64::from_bits(*bits) as f32;
                        f64::from(float4).to_bits() == *bits
                    }
                    other => panic!("{other} is not a float"),
                });
                if all_float4 {
                    FLOAT4
                } else {
                    FLOAT8
                }
            }
            Stored::Text(_) => TEXTS,
            Stored::Blob(first) => {
                let one_length = self.not_null().all(|element| match element {
                    Stored::Blob(blob) => blob.len() == first.len(),
                    other => panic!("{other} is not a blob"),
                });
                if one_length {
                    BLOBS_OF_ONE_LENGTH
                } else {
                    BLOBS
                }
            }
        }
    }

    /// One bit for each element, from the lowest bit of each byte: 0 for a NULL.
    fn bitmap(&self) -> Vec<u8> {
        let mut bitmap = vec![0; self.elements.len().div_ceil(8)];
        for (i, element) in self.elements.iter().enumerate() {
            if *element != Stored::Null {
                bitmap[i / 8] |= 1 << (i % 8);
            }
        }
        bitmap
    }

    fn not_null(&self) -> impl Iterator<Item = &Stored> {
        self.elements
            .iter()
            .filter(|element| **element != Stored::Null)
    }
}

/// The layout in the documentation of `functions/jsonb.rs`, from a `JsonbContainer` of
/// PostgreSQL: a number has no varlena header, and nothing has alignment padding.
fn jsonb_container(theirs: &[u8]) -> Vec<u8> {
    // The names of PostgreSQL's `jsonb.h`.
    const JB_CMASK: u32 = 0x0FFF_FFFF;
    const JB_FOBJECT: u32 = 0x2000_0000;
    const JENTRY_OFFLENMASK: u32 = 0x0FFF_FFFF;
    const JENTRY_TYPEMASK: u32 = 0x7000_0000;
    const JENTRY_HAS_OFF: u32 = 0x8000_0000;
    const JENTRY_ISSTRING: u32 = 0;
    const JENTRY_ISNUMERIC: u32 = 0x1000_0000;
    const JENTRY_ISCONTAINER: u32 = 0x5000_0000;

    let header = u32_at(theirs, 0);
    // An object has a key and a value for each pair.
    let children = (header & JB_CMASK) as usize * if header & JB_FOBJECT != 0 { 2 } else { 1 };
    let data = &theirs[4 + 4 * children..];

    let mut our_entries = Vec::new();
    let mut our_data = Vec::new();
    let mut start = 0;
    for i in 0..children {
        let entry = u32_at(theirs, 4 + 4 * i);
        let has_offset = entry & JENTRY_HAS_OFF != 0;
        let length_or_end = (entry & JENTRY_OFFLENMASK) as usize;
        let end = if has_offset {
            length_or_end
        } else {
            start + length_or_end
        };
        let aligned = start.next_multiple_of(4);
        let our_start = our_data.len();
        match entry & JENTRY_TYPEMASK {
            JENTRY_ISSTRING => our_data.extend(&data[start..end]),
            // After the varlena header.
            JENTRY_ISNUMERIC => our_data.extend(&data[aligned + 4..end]),
            JENTRY_ISCONTAINER => our_data.extend(jsonb_container(&data[aligned..end])),
            // true, false or null.
            _ => assert_eq!(start, end),
        }
        let our_length_or_end = if has_offset {
            our_data.len()
        } else {
            our_data.len() - our_start
        };
        let our_entry = entry & !JENTRY_OFFLENMASK | our_length_or_end as u32;
        our_entries.extend(our_entry.to_le_bytes());
        start = end;
    }
    [header.to_le_bytes().to_vec(), our_entries, our_data].concat()
}

pub(super) fn u32_at(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap())
}
