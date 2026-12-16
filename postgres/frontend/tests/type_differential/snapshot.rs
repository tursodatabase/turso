//! Catalog of the reference session, including its temporary row types.
use super::live_pg::LivePg;
use std::collections::{HashMap, HashSet};
use turso_core::ast::{DialectType, TypeId, TypeMod};
use turso_pg_typing::catalog::{Column, Relation};
use turso_pg_typing::resolve::{self, catalog::Subscript, CastMethod, ProcRow, TypeKind, TypeRow};
use turso_pg_typing::{Catalog, Coercion, FunctionRow, OperatorCandidate, OperatorRow};

#[derive(Default)]
pub struct Snapshot {
    pg: Option<LivePg>,
    db: String,
    namespaces: HashMap<String, i64>,
    path: Vec<i64>,
    readers: HashMap<i64, (String, i32, i64)>,
    types: HashMap<i64, TypeRow>,
    aliases: HashMap<String, i64>,
    names: HashMap<(i64, String), u32>,
    visible: HashMap<String, i64>,
    display: HashMap<i64, String>,
    casts: HashMap<(i64, i64), resolve::CastRow>,
    operators: HashMap<String, Vec<OperatorCandidate>>,
    opclasses: HashMap<String, Vec<i64>>,
    offsets: HashMap<i64, Vec<i64>>,
    negators: HashMap<u32, u32>,
    strategies: HashMap<u32, u8>,
    outputs: HashMap<u32, Vec<(String, u32)>>,
    argnames: HashMap<i64, Vec<String>>,
    procs: HashMap<String, Vec<Proc>>,
    functions: HashMap<u32, FunctionRow>,
    sets: HashSet<u32>,
    aggregates: HashMap<u32, (char, usize)>,
    ranges: HashMap<i64, (i64, i64, i64)>,
    collations: HashMap<(Option<i64>, String), u32>,
    parents: HashSet<(i64, i64)>,
    pub relations: Vec<Relation>,
    system_columns: HashMap<u32, Vec<Column>>,
}

struct Proc {
    oid: i64,
    ns: i64,
    kind: char,
    args: Vec<i64>,
    result: i64,
    variadic: i64,
    defaults: usize,
}

impl turso_pg_typing::LiteralReader for Snapshot {
    /// Supply the selected type's input routine. The only inputs to this
    /// probe are the base OID chosen by Rust and the unquoted constant.
    /// PostgreSQL never sees the enclosing expression here.
    fn read_literal(&self, oid: i64, text: &str) -> Result<(), resolve::ResolveError> {
        let escaped = text.replace('\\', "\\\\").replace('\'', "''");
        let (name, nargs, param) = &self.readers[&oid];
        let args = match nargs {
            1 => String::new(),
            2 => format!(", {param}::oid"),
            3 => format!(", {param}::oid, -1"),
            _ => panic!("unexpected input signature for {name}"),
        };
        let pg = self.pg.as_ref().unwrap();
        pg.query("SAVEPOINT literal").unwrap();
        let result = pg.query(&format!(
            "SELECT {name}(E'{escaped}'::cstring{args}) IS NULL"
        ));
        pg.query("ROLLBACK TO literal; RELEASE literal").unwrap();
        let Err(err) = result else {
            return Ok(());
        };
        let (state, message) = (err.sqlstate, err.message);
        // ResolveError uses static codes. Fail the harness on unexpected
        // server errors, including timeouts and connection failures.
        let code = [
            "0A000", "22000", "22001", "22003", "22007", "22008", "22009", "22015", "22021",
            "22023", "2202E", "22P02", "22P05", "3F000", "42601", "42602", "42704", "42804",
            "42P01", "54000",
        ]
        .into_iter()
        .find(|&c| c == state)
        .unwrap_or_else(|| panic!("unexpected input error for OID {oid}, {state} {message}"));
        Err(resolve::ResolveError::Analysis {
            code,
            step: message,
        })
    }
}

impl Snapshot {
    // A missing fixture must fail the test. Reporting an unsupported
    // feature here would let the oracle skip a query it can prepare.
    fn relation(&self, name: &str) -> &Relation {
        self.relations
            .iter()
            .find(|r| r.name == name)
            .unwrap_or_else(|| panic!("missing snapshot relation {name}"))
    }

    pub fn column(&self, table: &str, name: &str) -> Column {
        let r = self.relation(table);
        r.columns
            .iter()
            .chain(self.system_columns.get(&r.row_type).into_iter().flatten())
            .find(|c| c.name == name)
            .unwrap_or_else(|| panic!("missing snapshot column {table}.{name}"))
            .clone()
    }

    pub fn descriptor(&self, table: &turso_core::schema::Table) -> Relation {
        let name = table.name();
        let source = self.relation(name);
        // The physical table fixes attribute numbers. A virtual catalog
        // can expose a subset of the PostgreSQL columns in a different order.
        let mut relation = source.clone();
        relation.columns = table
            .columns()
            .iter()
            .map(|c| self.column(name, &c.name))
            .collect();
        relation.primary_key = source
            .primary_key
            .iter()
            .map(|&i| {
                relation
                    .columns
                    .iter()
                    .position(|c| c.name == source.columns[i].name)
            })
            .collect::<Option<Vec<_>>>()
            .unwrap_or_default();
        relation
    }

    pub fn read(pg: &LivePg, conn: &turso_core::Connection, fixture_schema: &str) -> Self {
        let rows = |sql: &str| {
            pg.query(sql)
                .unwrap()
                .into_iter()
                .map(|row| row.into_iter().map(Option::unwrap).collect::<Vec<_>>())
        };
        let mut s = Self {
            pg: Some(pg.clone()),
            ..Self::default()
        };
        for r in rows(
            "SELECT current_database(), current_setting('server_version_num'), pg_my_temp_schema()",
        ) {
            assert_eq!(r[1].parse::<u32>().unwrap() / 10000, 18);
            s.db.clone_from(&r[0]);
            if r[2] != "0" {
                s.namespaces.insert("pg_temp".into(), num(&r[2]));
            }
        }
        for r in rows("SELECT oid,nspname FROM pg_namespace") {
            s.namespaces.insert(r[1].clone(), num(&r[0]));
        }
        for r in rows(
            "SELECT x::regnamespace::oid FROM unnest(current_schemas(true)) x WHERE
             x::regnamespace::oid <> pg_my_temp_schema()",
        ) {
            s.path.push(num(&r[0]));
        }
        for r in rows(
            "SELECT t.oid, typname, typnamespace, typtype, typcategory, typispreferred,
             typelem, typarray, typbasetype, typcollation, typsubscript::regproc,
             pg_type_is_visible(t.oid) IS TRUE, format_type(t.oid, NULL),
             p.proisstrict, format('%I.%I', n.nspname, p.proname), p.pronargs,
             CASE WHEN typelem = 0 THEN t.oid ELSE typelem END
             FROM pg_type t JOIN pg_proc p ON p.oid = t.typinput
             JOIN pg_namespace n ON n.oid = p.pronamespace WHERE typisdefined",
        ) {
            let oid = num(&r[0]);
            s.readers
                .insert(oid, (r[14].clone(), num(&r[15]), num(&r[16])));
            let subscript = match r[10].as_str() {
                "array_subscript_handler" => Subscript::Array,
                "raw_array_subscript_handler" => Subscript::Raw(num(&r[6])),
                "jsonb_subscript_handler" => Subscript::Jsonb,
                "-" => Subscript::None,
                other => panic!("unknown subscript handler {other}"),
            };
            let kind = match r[3].as_str() {
                "b" => TypeKind::Base,
                "d" => TypeKind::Domain,
                "c" => TypeKind::Composite,
                "e" => TypeKind::Enum,
                "p" => TypeKind::Pseudo,
                "r" => TypeKind::Range,
                "m" => TypeKind::Multirange,
                other => panic!("unknown type kind {other}"),
            };
            s.types.insert(
                oid,
                TypeRow {
                    base: num(&r[8]),
                    collation: num(&r[9]),
                    subscript,
                    category: num(&r[4]),
                    is_preferred: r[5] == "t",
                    input_strict: r[13] == "t",
                    kind,
                    array_element: if subscript == Subscript::Array {
                        num(&r[6])
                    } else {
                        0
                    },
                    array_type: num(&r[7]),
                },
            );
            s.names.insert((num(&r[2]), r[1].clone()), oid as u32);
            if r[11] == "t" {
                s.visible.insert(r[1].clone(), oid);
                s.aliases.insert(r[12].clone(), oid);
            }
            s.display.insert(oid, r[12].clone());
        }
        for r in rows(
            "SELECT castsource, casttarget, castfunc::oid, castcontext, castmethod FROM
             pg_cast",
        ) {
            s.casts.insert(
                (num(&r[0]), num(&r[1])),
                resolve::CastRow {
                    context: match r[3].as_str() {
                        "i" => Coercion::Implicit,
                        "a" => Coercion::Assignment,
                        "e" => Coercion::Explicit,
                        _ => unreachable!(),
                    },
                    method: match r[4].as_str() {
                        "b" => CastMethod::Binary,
                        "f" => CastMethod::Function(num(&r[2])),
                        "i" => CastMethod::InputOutput,
                        _ => unreachable!(),
                    },
                },
            );
        }
        for r in rows(
            "SELECT oid, oprnamespace, oprname, oprleft, oprright, oprresult, oprcode::oid,
             oprnegate FROM pg_operator ORDER BY oid",
        ) {
            s.negators.insert(num(&r[0]), num(&r[7]));
            s.operators
                .entry(r[2].clone())
                .or_default()
                .push(OperatorCandidate {
                    namespace: num(&r[1]),
                    left: (r[3] != "0").then(|| num(&r[3])),
                    right: num(&r[4]),
                    row: OperatorRow {
                        oid: num(&r[0]),
                        result: num(&r[5]),
                        function: num(&r[6]),
                    },
                });
        }
        for r in rows(
            "SELECT amname,opcintype FROM pg_opclass JOIN pg_am ON opcmethod = pg_am.oid
             WHERE opcdefault",
        ) {
            s.opclasses
                .entry(r[0].clone())
                .or_default()
                .push(num(&r[1]));
        }
        for r in rows(
            "SELECT opcintype, amprocrighttype FROM pg_amproc
            JOIN pg_opclass ON opcfamily=amprocfamily AND opcintype=amproclefttype
            JOIN pg_am ON opcmethod=pg_am.oid
            WHERE opcdefault AND amname='btree' AND amprocnum=3",
        ) {
            s.offsets.entry(num(&r[0])).or_default().push(num(&r[1]));
        }
        for r in rows(
            "SELECT amopopr, amopstrategy FROM pg_amop JOIN pg_am ON amopmethod = pg_am.oid
             WHERE amname = 'btree' AND amoppurpose = 's'",
        ) {
            *s.strategies.entry(num(&r[0])).or_default() |= 1 << num::<u8>(&r[1]);
        }
        for r in rows(
            "SELECT p.oid, n.name FROM pg_proc p CROSS JOIN LATERAL unnest(proargnames)
             WITH ORDINALITY n(name, i) WHERE proargmodes IS NULL OR proargmodes[i] IN
             ('i', 'b', 'v') ORDER BY p.oid, i",
        ) {
            s.argnames.entry(num(&r[0])).or_default().push(r[1].clone());
        }
        for r in rows(
            "SELECT p.oid, coalesce(proargnames[i], ''), proallargtypes[i]
             FROM pg_proc p CROSS JOIN LATERAL generate_subscripts(proargmodes, 1) AS i
             WHERE proargmodes[i] IN ('o','b','t') ORDER BY p.oid, i",
        ) {
            s.outputs
                .entry(num(&r[0]))
                .or_default()
                .push((r[1].clone(), num(&r[2])));
        }
        for r in rows(
            "SELECT oid, proname, pronamespace, prokind, proargtypes, prorettype,
             provariadic, pronargdefaults, proretset FROM pg_proc ORDER BY oid",
        ) {
            let p = Proc {
                oid: num(&r[0]),
                ns: num(&r[2]),
                kind: num(&r[3]),
                args: r[4].split_whitespace().map(num).collect(),
                result: num(&r[5]),
                variadic: num(&r[6]),
                defaults: num(&r[7]),
            };
            s.functions.insert(
                p.oid as u32,
                FunctionRow {
                    arg_count: p.args.len(),
                    result: p.result as u32,
                },
            );
            if r[8] == "t" {
                s.sets.insert(p.oid as u32);
            }
            s.procs.entry(r[1].clone()).or_default().push(p);
        }
        for r in rows("SELECT aggfnoid::oid,aggkind,aggnumdirectargs FROM pg_aggregate") {
            s.aggregates.insert(num(&r[0]), (num(&r[1]), num(&r[2])));
        }
        for r in rows("SELECT rngtypid,rngsubtype,rngmultitypid FROM pg_range") {
            let range = (num(&r[0]), num(&r[1]), num(&r[2]));
            s.ranges.insert(range.0, range);
            s.ranges.insert(range.2, range);
        }
        for r in rows(
            "SELECT collname, oid, collnamespace, pg_collation_is_visible(oid) IS TRUE FROM
             pg_collation WHERE collencoding IN (-1,
             pg_char_to_encoding(current_setting('server_encoding')))",
        ) {
            s.collations
                .insert((Some(num(&r[2])), r[0].clone()), num(&r[1]));
            if r[3] == "t" {
                s.collations.insert((None, r[0].clone()), num(&r[1]));
            }
        }
        for r in rows(
            "WITH RECURSIVE ancestors(c, p) AS (SELECT inhrelid, inhparent FROM pg_inherits
             UNION SELECT c, inhparent FROM ancestors JOIN pg_inherits ON inhrelid = p)
             SELECT l.reltype, r.reltype FROM ancestors JOIN pg_class l ON l.oid = c JOIN
             pg_class r ON r.oid = p",
        ) {
            s.parents.insert((num(&r[0]), num(&r[1])));
        }
        for r in rows(
            "SELECT c.relname, c.reltype, a.attname, a.atttypid,
             a.atttypmod, a.attcollation, (a.attnum = ANY (k.conkey)) IS TRUE, a.attnum
             FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid
             LEFT JOIN pg_constraint k ON k.conrelid = c.oid AND k.contype = 'p'
             AND NOT k.condeferrable WHERE c.reltype<>0 AND NOT a.attisdropped AND
             pg_table_is_visible(c.oid) ORDER BY c.oid, a.attnum",
        ) {
            let row_type = num(&r[1]);
            if s.relations.last().is_none_or(|t| t.row_type != row_type) {
                s.relations.push(Relation {
                    name: r[0].clone(),
                    row_type,
                    ..Default::default()
                });
            }
            let relation = s.relations.last_mut().unwrap();
            let column = Column {
                name: r[2].clone(),
                ty: DialectType {
                    id: TypeId(num(&r[3])),
                    modifier: TypeMod(num(&r[4])),
                },
                collation: num(&r[5]),
            };
            // Hidden attributes can occur on a bound catalog table, but
            // they do not contribute fields to its composite type.
            if num::<i16>(&r[7]) < 0 {
                s.system_columns.entry(row_type).or_default().push(column);
                continue;
            }
            if r[6] == "t" {
                relation.primary_key.push(relation.columns.len());
            }
            relation.columns.push(column);
        }
        // The fixture's private schema stands in for public. A type with
        // the same name in another schema has its own OID and array OID.
        let schema = conn.current_schema();
        let mut oids = HashMap::new();
        for (_, def) in schema.type_registry().user_types() {
            let ns = match def.namespace().unwrap() {
                crate::namespace::PUBLIC_NAMESPACE => fixture_schema,
                id => schema.namespace_name(id).unwrap(),
            };
            let oid = i64::from(s.names[&(s.namespaces[ns], def.display_name().to_owned())]);
            let key = def.stored_name();
            s.aliases.insert(key.to_owned(), oid);
            oids.insert(key.to_owned(), (oid, s.types[&oid].array_type));
        }
        if !oids.is_empty() {
            crate::schema_state::schema_state(&schema)
                .unwrap()
                .oracle_type_oids
                .set(oids)
                .unwrap();
            for ty in crate::catalog::user_types(&schema) {
                let key = ty.def.stored_name();
                assert_eq!(
                    crate::catalog::stored_type_oid(&schema, key),
                    Some(ty.oid),
                    "{key}"
                );
            }
        }
        let counts = rows(
            "SELECT (SELECT count(*) FROM pg_proc), (SELECT count(*) FROM pg_operator),
             (SELECT count(*) FROM pg_cast), (SELECT count(*) FROM pg_type WHERE
             typisdefined)",
        )
        .next()
        .unwrap();
        assert_eq!(
            counts.iter().map(|c| num::<usize>(c)).collect::<Vec<_>>(),
            [
                s.functions.len(),
                s.operators.values().map(Vec::len).sum(),
                s.casts.len(),
                s.types.len()
            ]
        );
        s
    }
}

fn num<T: std::str::FromStr>(value: &str) -> T
where
    T::Err: std::fmt::Debug,
{
    value.parse().unwrap()
}

impl resolve::Catalog for Snapshot {
    fn argument_names(&self, oid: i64) -> Vec<String> {
        self.argnames.get(&oid).cloned().unwrap_or_default()
    }
    fn pg_type(&self, oid: i64) -> Option<TypeRow> {
        self.types.get(&oid).copied()
    }
    fn pg_type_oid(&self, name: &str) -> Option<i64> {
        self.visible.get(name).copied()
    }
    fn pg_cast(&self, source: i64, target: i64) -> Option<resolve::CastRow> {
        self.casts.get(&(source, target)).copied()
    }
    fn pg_proc(&self, name: &str) -> Vec<ProcRow<'_>> {
        self.procs
            .get(name)
            .into_iter()
            .flatten()
            .map(|p| ProcRow {
                oid: p.oid,
                namespace: p.ns,
                kind: p.kind,
                arg_types: &p.args,
                result: p.result,
                variadic: p.variadic,
                default_count: p.defaults,
            })
            .collect()
    }
    fn format_type_name(&self, oid: i64) -> String {
        self.display[&oid].clone()
    }
    fn range(&self, oid: i64) -> Option<(i64, i64, i64)> {
        self.ranges.get(&oid).copied()
    }
    fn inherits(&self, child: i64, parent: i64) -> bool {
        self.parents.contains(&(child, parent))
    }
}

impl Catalog for Snapshot {
    fn type_oid(&self, name: &str) -> Option<u32> {
        // Cast targets can use the spelling that format_type emits.
        let name = if name == "TEXT" { "text" } else { name };
        self.visible
            .get(name)
            .or_else(|| self.aliases.get(name))
            .map(|&n| n as u32)
    }
    fn qualified_type(&self, ns: i64, name: &str) -> Option<u32> {
        self.names.get(&(ns, name.to_string())).copied()
    }
    fn namespace(&self, name: &str) -> Option<i64> {
        self.namespaces.get(name).copied()
    }
    fn database(&self) -> Option<&str> {
        Some(&self.db)
    }
    fn search_path(&self) -> &[i64] {
        &self.path
    }
    fn operators(&self, name: &str) -> Vec<OperatorCandidate> {
        self.operators.get(name).cloned().unwrap_or_default()
    }
    fn collation(&self, ns: Option<i64>, name: &str) -> Option<u32> {
        let name = if name == "BINARY" { "C" } else { name };
        self.collations.get(&(ns, name.to_owned())).copied()
    }
    fn default_opclass_types(&self, method: &str) -> Vec<i64> {
        self.opclasses[method].clone()
    }
    fn range_offsets(&self, input: i64) -> Vec<i64> {
        self.offsets.get(&input).cloned().unwrap_or_default()
    }
    fn negator(&self, operator: u32) -> u32 {
        self.negators[&operator]
    }
    fn strategies(&self, operator: u32) -> u8 {
        self.strategies.get(&operator).copied().unwrap_or_default()
    }
    fn returns_set(&self, oid: u32) -> bool {
        self.sets.contains(&oid)
    }
    fn output_parameters(&self, oid: u32) -> Vec<(String, u32)> {
        self.outputs.get(&oid).cloned().unwrap_or_default()
    }
    fn aggregate(&self, oid: u32) -> Option<(char, usize)> {
        self.aggregates.get(&oid).copied()
    }
    fn function(&self, oid: u32) -> Option<FunctionRow> {
        self.functions.get(&oid).copied()
    }
    fn comparison(&self, _: u32) -> Option<turso_core::ast::Operator> {
        None
    }
}

#[test]
#[ignore = "requires PG_DSN"]
fn catalog_columns_include_system_attributes() {
    let pg = LivePg::connect_from_env().unwrap();
    let conn = super::fixture(&pg, "CREATE TABLE ty(i int)", true);
    let snapshot = super::snapshot(conn.inner()).unwrap();
    assert_eq!(snapshot.relation("ty").columns.len(), 1);
    // Inlining obj_description binds pg_description, including the
    // hidden tableoid column. A missing fixture row would skip the case.
    let sql = "SELECT obj_description(2200, 'pg_namespace')";
    let stmt = conn.prepare(sql).unwrap();
    assert_eq!(super::describe(&stmt, sql), pg.describe(sql).unwrap());
}
