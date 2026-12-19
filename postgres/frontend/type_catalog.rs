//! Stored pg_type rows. The schema caches the same rows that SQL sees
//! through the catalog overlay. The built-in rows live in the executable.

use std::collections::HashMap;
use std::sync::Arc;

use turso_core::schema::{type_key::TypeKey, Schema};
use turso_core::{
    CatalogApply, CmdContext, DomainDefinition, Insn, LimboError, NamespaceId, ProgramBuilder,
    Result, Value,
};
use turso_pg_catalog::{CatalogTable, Oid, PgType};

use crate::catalog::{pg_type_oid, role_oid};
use crate::catalog_table::catalog;
use crate::catalog_writer::{CatalogWriter, Duplicates, RowRegs};
use crate::schema_state::{change_schema_state, emit_catalog_apply, schema_state};

#[derive(Debug, Clone, Default)]
pub(crate) struct TypeCatalog {
    rows: HashMap<Oid, PgType<String>>,
    names: HashMap<TypeKey, Oid>,
}

pub(crate) fn by_oid(schema: &Schema, oid: i64) -> Option<PgType<&str>> {
    let oid = Oid::try_from(oid).ok()?;
    if let Some(row) = PgType::by_oid(oid) {
        return Some(*row);
    }
    Some(schema_state(schema)?.types.rows.get(&oid)?.as_ref())
}

pub(crate) fn by_key<'a>(schema: &'a Schema, key: &TypeKey) -> Option<PgType<&'a str>> {
    let types = &schema_state(schema)?.types;
    Some(types.rows.get(types.names.get(key)?)?.as_ref())
}

pub(crate) fn declared<'a>(schema: &'a Schema, name: &str) -> Option<PgType<&'a str>> {
    let key = TypeKey::parse(name);
    if key.namespace().is_some() {
        by_key(schema, &key)
    } else {
        by_oid(schema, pg_type_oid(key.name())?)
    }
}

pub(crate) fn key(row: &PgType<&str>) -> TypeKey {
    TypeKey::new(NamespaceId::new(row.typnamespace), row.typname)
}

pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(NamespaceId::ROOT, PgType::NAME)
        .then(|| "SELECT * FROM pg_type".to_owned())
}

impl TypeCatalog {
    pub(crate) fn new(rows: &[Vec<Value>]) -> Result<Self> {
        let mut types = Self::default();
        for row in rows {
            types.insert(row)?;
        }
        for row in types.rows.values() {
            let valid = match row.typtype {
                'd' | 'e' => types.rows.get(&row.typarray).is_some_and(|a| {
                    a.typelem == row.oid && a.typnamespace == row.typnamespace && a.typtype == 'b'
                }),
                'b' => types
                    .rows
                    .get(&row.typelem)
                    .is_some_and(|t| t.typarray == row.oid && t.typtype != 'b'),
                _ => false,
            };
            if !valid {
                return Err(LimboError::Corrupt(format!(
                    "pg_type has a broken array link for {}",
                    row.oid
                )));
            }
        }
        Ok(types)
    }

    fn insert(&mut self, values: &[Value]) -> Result<()> {
        let row = decode(values)?;
        if i64::from(row.oid) < crate::classes::FIRST_NORMAL_OBJECT_ID
            || self.names.insert(key(&row.as_ref()), row.oid).is_some()
            || self.rows.insert(row.oid, row).is_some()
        {
            return Err(LimboError::Corrupt(
                "invalid or duplicate pg_type key".into(),
            ));
        }
        Ok(())
    }
}

/// Both the schema loader and the DDL instruction read the columns in
/// PostgreSQL catalog order. The oid is the rowid of the stored table.
fn decode(values: &[Value]) -> Result<PgType<String>> {
    let invalid = || LimboError::Corrupt(format!("invalid pg_type row: {values:?}"));
    if values.len() != PgType::COLUMN_TYPES.len() || !matches!(values[31], Value::Null) {
        return Err(invalid());
    }
    let int = |i: usize| values[i].as_int().ok_or_else(invalid);
    let oid = |i| Oid::try_from(int(i)?).map_err(|_| invalid());
    let flag = |i| match int(i)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(invalid()),
    };
    let byte = |i| u8::try_from(int(i)?).map(char::from).map_err(|_| invalid());
    let text = |i: usize| match &values[i] {
        Value::Null => Ok(None),
        Value::Text(s) => Ok(Some(s.as_str().to_owned())),
        _ => Err(invalid()),
    };
    Ok(PgType {
        oid: oid(0)?,
        typname: text(1)?.ok_or_else(invalid)?,
        typnamespace: oid(2)?,
        typowner: oid(3)?,
        typlen: int(4)?.try_into().map_err(|_| invalid())?,
        typbyval: flag(5)?,
        typtype: byte(6)?,
        typcategory: byte(7)?,
        typispreferred: flag(8)?,
        typisdefined: flag(9)?,
        typdelim: byte(10)?,
        typrelid: oid(11)?,
        typsubscript: oid(12)?,
        typelem: oid(13)?,
        typarray: oid(14)?,
        typinput: oid(15)?,
        typoutput: oid(16)?,
        typreceive: oid(17)?,
        typsend: oid(18)?,
        typmodin: oid(19)?,
        typmodout: oid(20)?,
        typanalyze: oid(21)?,
        typalign: byte(22)?,
        typstorage: byte(23)?,
        typnotnull: flag(24)?,
        typbasetype: oid(25)?,
        typtypmod: int(26)?.try_into().map_err(|_| invalid())?,
        typndims: int(27)?.try_into().map_err(|_| invalid())?,
        typcollation: oid(28)?,
        typdefaultbin: text(29)?,
        typdefault: text(30)?,
        typacl: None,
    })
}

/// Allocate the array and its element together. pg_enum needs the element
/// oid before it can write the labels of a new enum.
pub(crate) fn emit_create(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    name: &str,
    domain: Option<DomainDefinition<'_>>,
) -> Result<usize> {
    let key = TypeKey::parse(name);
    let namespace = key.namespace().expect("a user type has a namespace");
    let owner = role_oid(ctx.connection.current_role()) as Oid;
    let writer = open_writer(program, ctx.schema)?;
    // A user can take the name of an automatically generated array.
    // Move that array first so existing references keep the same OID.
    let moved = if let Some(existing) = by_key(ctx.schema, &key) {
        assert_ne!(
            existing.typelem, 0,
            "DDL already checked for duplicate types"
        );
        let new_name = array_name(ctx.schema, &key, None);
        let oid = program.alloc_register();
        program.emit_int(i64::from(existing.oid), oid);
        let row = writer.seek_row(
            program,
            oid,
            format!("missing pg_type oid {}", existing.oid),
        );
        writer.update(program, &row, &[1], Duplicates::Refuse, |program| {
            program.emit_insn(Insn::String8 {
                value: new_name.clone(),
                dest: row.column(1),
            });
        });
        emit_catalog_apply(program, Change::Drop(existing.oid), vec![]);
        cache_row(program, &row);
        Some(new_name)
    } else {
        None
    };
    let array_name = array_name(ctx.schema, &key, moved.as_deref());
    let default = domain.and_then(|d| d.default).map(ToString::to_string);
    let mut element = PgType {
        oid: 0,
        typname: key.name(),
        typnamespace: namespace.as_u32(),
        typowner: owner,
        typlen: 4,
        typbyval: true,
        typtype: 'e',
        typcategory: 'E',
        typispreferred: false,
        typisdefined: true,
        typdelim: ',',
        typrelid: 0,
        typsubscript: 0,
        typelem: 0,
        typarray: 0,
        typinput: type_procedure("enum_in"),
        typoutput: type_procedure("enum_out"),
        typreceive: type_procedure("enum_recv"),
        typsend: type_procedure("enum_send"),
        typmodin: 0,
        typmodout: 0,
        typanalyze: 0,
        typalign: 'i',
        typstorage: 'p',
        typnotnull: false,
        typbasetype: 0,
        typtypmod: -1,
        typndims: 0,
        typcollation: 0,
        typdefaultbin: None,
        typdefault: None,
        typacl: None,
    };
    if let Some(domain) = domain {
        let base = declared(ctx.schema, domain.base).ok_or_else(|| missing(domain.base))?;
        element = PgType {
            typlen: base.typlen,
            typbyval: base.typbyval,
            typtype: 'd',
            typcategory: base.typcategory,
            typdelim: base.typdelim,
            typinput: type_procedure("domain_in"),
            typoutput: base.typoutput,
            typreceive: type_procedure("domain_recv"),
            typsend: base.typsend,
            typalign: base.typalign,
            typstorage: base.typstorage,
            typnotnull: domain.not_null,
            typbasetype: base.oid,
            typcollation: base.typcollation,
            typdefault: default.as_deref().or(base.typdefault),
            ..element
        };
    }
    // All arrays have the same access and I/O functions. Use the
    // catalog's int4[] row for those fields.
    let array = PgType {
        oid: 0,
        typname: array_name.as_str(),
        typnamespace: element.typnamespace,
        typowner: owner,
        typelem: 0,
        typalign: if element.typalign == 'd' { 'd' } else { 'i' },
        typcollation: element.typcollation,
        ..*PgType::by_oid(1007).expect("int4[] has a built-in row")
    };
    let array_regs = writer.alloc_row_with_oid(program, ctx)?;
    let element_regs = writer.alloc_row_with_oid(program, ctx)?;
    emit_row(
        program,
        &writer,
        element_regs,
        element,
        14,
        array_regs.rowid,
    );
    emit_row(program, &writer, array_regs, array, 13, element_regs.rowid);
    Ok(element_regs.rowid)
}

/// The enum and domain I/O procedures each have one signature in pg_catalog.
fn type_procedure(name: &str) -> Oid {
    let mut rows = turso_pg_catalog::PG_PROC.iter().filter(|row| {
        row.pronamespace == turso_pg_catalog::PG_CATALOG_NAMESPACE && row.proname == name
    });
    let row = rows.next().expect("pg_proc has the type I/O procedure");
    assert!(rows.next().is_none(), "ambiguous type I/O procedure {name}");
    row.oid
}

/// The name of a new array must also avoid the name assigned to another
/// array in this statement, which the schema snapshot cannot see yet.
fn array_name(schema: &Schema, key: &TypeKey, reserved: Option<&str>) -> String {
    let namespace = key.namespace().expect("a user type has a namespace");
    let initial = format!("_{}", key.name());
    let mut array_name =
        turso_pg_parser::translator::clip_to_identifier_length(&initial).to_owned();
    let mut suffix = 0;
    while by_key(schema, &TypeKey::new(namespace, &array_name)).is_some()
        || array_name == key.name()
        || reserved == Some(array_name.as_str())
    {
        suffix += 1;
        array_name = turso_pg_parser::translator::make_object_name(
            "",
            Some(key.name()),
            &suffix.to_string(),
        );
    }
    array_name
}

fn open_writer(program: &mut ProgramBuilder, schema: &Schema) -> Result<CatalogWriter> {
    CatalogWriter::open(program, schema, catalog::<PgType>())?
        .ok_or_else(|| LimboError::Corrupt("the database has no pg_type".into()))
}

fn emit_row(
    program: &mut ProgramBuilder,
    writer: &CatalogWriter,
    row: RowRegs,
    ty: PgType<&str>,
    link: usize,
    other: usize,
) {
    program.emit_insn(Insn::String8 {
        value: ty.typname.to_string(),
        dest: row.column(1),
    });
    let fields = [
        ty.typnamespace as i64,
        ty.typowner as i64,
        ty.typlen as i64,
        ty.typbyval as i64,
        ty.typtype as i64,
        ty.typcategory as i64,
        ty.typispreferred as i64,
        ty.typisdefined as i64,
        ty.typdelim as i64,
        ty.typrelid as i64,
        ty.typsubscript as i64,
        ty.typelem as i64,
        ty.typarray as i64,
        ty.typinput as i64,
        ty.typoutput as i64,
        ty.typreceive as i64,
        ty.typsend as i64,
        ty.typmodin as i64,
        ty.typmodout as i64,
        ty.typanalyze as i64,
        ty.typalign as i64,
        ty.typstorage as i64,
        ty.typnotnull as i64,
        ty.typbasetype as i64,
        ty.typtypmod as i64,
        ty.typndims as i64,
        ty.typcollation as i64,
    ];
    for (i, value) in fields.into_iter().enumerate() {
        let dest = row.column(2 + i);
        if i + 2 == link {
            program.emit_insn(Insn::Copy {
                src_reg: other,
                dst_reg: dest,
                extra_amount: 0,
            });
        } else {
            program.emit_int(value, dest);
        }
    }
    if let Some(default) = ty.typdefault {
        program.emit_insn(Insn::String8 {
            value: default.to_string(),
            dest: row.column(30),
        });
    }
    writer.insert(program, &row);
    cache_row(program, &row);
}

fn cache_row(program: &mut ProgramBuilder, row: &RowRegs) {
    let regs = std::iter::once(row.rowid)
        .chain(row.column(1)..row.column(PgType::COLUMN_TYPES.len()))
        .collect();
    emit_catalog_apply(program, Change::Create, regs);
}

pub(crate) fn missing(name: &str) -> LimboError {
    LimboError::Corrupt(format!("no pg_type row for {name}"))
}

pub(crate) fn emit_drop(program: &mut ProgramBuilder, schema: &Schema, name: &str) -> Result<()> {
    let ty = by_key(schema, &TypeKey::parse(name)).ok_or_else(|| missing(name))?;
    if ty.typtype == 'e' {
        crate::enum_labels::emit_delete_enum_labels(program, schema, i64::from(ty.oid))?;
    }
    let writer = open_writer(program, schema)?;
    for oid in [ty.typarray, ty.oid] {
        let reg = program.alloc_register();
        program.emit_int(i64::from(oid), reg);
        let row = writer.seek_row(program, reg, format!("missing pg_type oid {oid}"));
        writer.delete(program, &row);
        emit_catalog_apply(program, Change::Drop(oid), vec![]);
    }
    Ok(())
}

#[derive(Debug)]
enum Change {
    Create,
    Drop(Oid),
}

impl CatalogApply for Change {
    fn apply(&self, schema: &mut Schema, values: &[Value]) -> Result<()> {
        change_schema_state(schema, |state| {
            let types = Arc::make_mut(&mut state.types);
            match *self {
                Self::Create => types.insert(values),
                Self::Drop(oid) => {
                    let row = types
                        .rows
                        .remove(&oid)
                        .ok_or_else(|| missing(&oid.to_string()))?;
                    types.names.remove(&key(&row.as_ref()));
                    Ok(())
                }
            }
        })
    }
}
