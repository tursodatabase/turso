use turso_pg_catalog::{PgOperator, PgProc, PG_OPERATOR, PG_PROC};
use turso_pg_typing::{BuiltinCatalog, Catalog, Column, Relation};

pub struct Lcg(pub u64);

impl Lcg {
    pub fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }

    pub fn one_in(&mut self, n: u64) -> bool {
        self.next() % n == 0
    }

    pub fn below(&mut self, n: usize) -> usize {
        (self.next() as usize) % n
    }

    pub fn pick<'a, T>(&mut self, options: &'a [T]) -> &'a T {
        &options[self.below(options.len())]
    }
}

pub struct ScalarType {
    pub typname: &'static str,
    pub sql_name: &'static str,
    pub literals: &'static [&'static str],
}

const fn scalar(
    typname: &'static str,
    sql_name: &'static str,
    literals: &'static [&'static str],
) -> ScalarType {
    ScalarType {
        typname,
        sql_name,
        literals,
    }
}

pub const SCALAR_TYPES: &[ScalarType] = &[
    scalar("int2", "smallint", &["1", "-7", "300", "32767"]),
    scalar("int4", "integer", &["1", "42", "-5", "2147483647"]),
    scalar("int8", "bigint", &["9000000000", "-1", "3"]),
    scalar(
        "numeric",
        "numeric",
        &["1.5", "-0.25", "12345678901234567890", "0"],
    ),
    scalar("float4", "real", &["1.5", "-0.5", "1e10"]),
    scalar("float8", "double precision", &["2.5", "1e10", "-1e-3"]),
    scalar("text", "text", &["'abc'", "''", "'Hello World'", "'a%'"]),
    scalar("varchar", "character varying", &["'abc'", "'x y'"]),
    scalar("bpchar", "character", &["'a'", "'ab '"]),
    scalar("bool", "boolean", &["true", "false"]),
    scalar(
        "date",
        "date",
        &["'2024-02-29'", "'1999-12-31'", "'infinity'"],
    ),
    scalar(
        "timestamp",
        "timestamp without time zone",
        &["'2024-02-29 12:30:00'", "'2024-02-29 12:30:00.123456'"],
    ),
    scalar(
        "timestamptz",
        "timestamp with time zone",
        &["'2024-02-29 12:30:00+00'", "'2024-02-29 12:30:00-08'"],
    ),
    scalar("interval", "interval", &["'1 day'", "'2 hours 3 minutes'"]),
    scalar(
        "time",
        "time without time zone",
        &["'12:30:00'", "'23:59:59.5'"],
    ),
    scalar(
        "timetz",
        "time with time zone",
        &["'12:30:00+02'", "'00:00:00-05'"],
    ),
    scalar("uuid", "uuid", &["'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'"]),
    scalar("bytea", "bytea", &["'\\x6162'", "'\\x'"]),
    scalar("oid", "oid", &["1", "2200"]),
    scalar("inet", "inet", &["'10.0.0.1'", "'10.0.0.0/8'"]),
    scalar("macaddr", "macaddr", &["'08:00:2b:01:02:03'"]),
    scalar("json", "json", &["'{\"a\":1}'", "'[1,2]'", "'null'"]),
    scalar("jsonb", "jsonb", &["'{\"a\":1}'", "'[1,2]'", "'\"x\"'"]),
    scalar("name", "name", &["'abc'", "'x'"]),
    scalar("char", "\"char\"", &["'a'", "'z'"]),
    scalar("money", "money", &["'1.50'", "'$2.00'"]),
    scalar("bit", "bit", &["B'1'", "B'0'"]),
    scalar("varbit", "bit varying", &["B'101'", "B''"]),
    scalar("point", "point", &["'(1,2)'", "'(0,0)'"]),
    scalar("int4range", "int4range", &["'[1,2)'", "'empty'"]),
    scalar(
        "daterange",
        "daterange",
        &["'[2020-01-01,2020-02-01)'", "'empty'"],
    ),
    scalar("tsvector", "tsvector", &["'a b'", "'fat:2 cat:3'"]),
    scalar("int2vector", "int2vector", &["'1 2'", "''"]),
    scalar("oidvector", "oidvector", &["'1 2'", "''"]),
];

const ARRAY_ELEMENTS: &[&str] = &[
    "int4",
    "text",
    "int8",
    "float8",
    "bool",
    "int2",
    "varchar",
    "numeric",
    "date",
    "timestamp",
    "uuid",
    "jsonb",
];

const COLLATIONS: &[&str] = &["C", "POSIX", "default", "ucs_basic", "nope"];

const OUTPUT_NAMES: &[&str] = &[
    "a",
    "b",
    "x",
    "\"Mixed Case\"",
    "\"select\"",
    "\"a\"\"b\"",
    "text",
    "\"?column?\"",
    "c_int4",
    "coalesce",
];

const NUMBERS: &[&str] = &[
    "0",
    "1",
    "42",
    "2147483647",
    "2147483648",
    "9223372036854775807",
    "9223372036854775808",
    "0x1F",
    "0x80000000",
    "0o17",
    "0b101",
    "1_000",
    "10_000_000_000",
    "1.5",
    ".5",
    "5.",
    "1e10",
    "1.5e-3",
    "1E400",
    "(- 5)",
    "(- 2147483648)",
    "(- 2147483649)",
    "(- 0x80000000)",
    "(- 1.5)",
    "(+ 3)",
];

const STRING_FORMS: &[&str] = &[
    "'abc'",
    "''",
    "E'a\\nb'",
    "E'\\x41'",
    "$$dollar$$",
    "$tag$a'b$tag$",
    "U&'d\\0061t\\+000061'",
    "'it''s'",
    "B'101'",
    "X'1F'",
];

const BAD_LITERALS: &[&str] = &[
    "E'\\ud800'",
    "E'\\0'",
    "E'\\u00'",
    "U&'\\00'",
    "U&'a' UESCAPE '+'",
    "U&'\\ud800'",
    "E'\\U00110000'",
    "0x",
    "1a",
    "1e",
    "$$abc",
    "''''",
    "'abc",
    "B'12'",
    "X'GG'",
    "1__0",
    "U&\"\\00\"",
    "(U&'a' || E'\\u00')",
    "(U&'\\0061' || E'\\u00')",
    "$1",
    "1_",
    ".",
];

const SQL_VALUE_FUNCTIONS: &[&str] = &[
    "CURRENT_DATE",
    "CURRENT_TIME",
    "CURRENT_TIME(2)",
    "CURRENT_TIMESTAMP",
    "CURRENT_TIMESTAMP(3)",
    "LOCALTIME",
    "LOCALTIME(1)",
    "LOCALTIMESTAMP",
    "LOCALTIMESTAMP(4)",
    "CURRENT_ROLE",
    "CURRENT_USER",
    "USER",
    "SESSION_USER",
    "CURRENT_CATALOG",
    "CURRENT_SCHEMA",
    "CURRENT_TIMESTAMP(-1)",
    "CURRENT_TIME(9)",
];

const TYPMOD_TYPES: &[&str] = &[
    "numeric(6, 2)",
    "numeric(6)",
    "numeric(0)",
    "numeric(1001)",
    "numeric(5, 6)",
    "numeric(-1)",
    "character varying(4)",
    "character varying(0)",
    "character(3)",
    "character(0)",
    "varchar(2)",
    "char(1)",
    "timestamp(2)",
    "timestamp(7)",
    "timestamp(0) without time zone",
    "timestamp(3) with time zone",
    "time(1)",
    "time(3) with time zone",
    "interval(3)",
    "interval second(2)",
    "interval year to month",
    "interval day to second(1)",
    "float(10)",
    "float(60)",
    "float(0)",
    "bit(3)",
    "bit(0)",
    "bit varying(2)",
    "bit varying(0)",
    "text(3)",
    "integer(2)",
    "numeric(2)[]",
    "character varying(3)[]",
];

pub struct Case {
    pub relations: Vec<Relation>,
    pub from: String,
}

#[derive(Clone)]
struct ColumnSpec {
    name: String,
    sql_type: String,
    type_id: i64,
    typmod: i32,
    collation: i64,
}

#[derive(Clone)]
pub struct Overload {
    pub oid: u32,
    pub name: &'static str,
    pub args: Vec<i64>,
    pub result: i64,
    pub operator: bool,
    pub variadic: bool,
    pub kind: char,
}

pub struct Generator {
    pub r: Lcg,
    pub wrong_args: bool,
    pub use_columns: bool,
    alias: Option<String>,
    select_list_names: Vec<&'static str>,
    select_list_length: usize,
    pub row_type: i64,
    pub row_array_type: i64,
    catalog: &'static BuiltinCatalog,
    types: Vec<(i64, &'static ScalarType)>,
    elements: Vec<i64>,
    columns: Vec<ColumnSpec>,
    overloads: Vec<Overload>,
    pub calls: usize,
    pub leaves: usize,
}

impl Generator {
    pub fn new(seed: u64, wrong_args: bool, executes: bool) -> Generator {
        let catalog = BuiltinCatalog::get();
        let oid = |name: &str| catalog.pg_type_oid(name).expect("a built-in type");
        let types: Vec<(i64, &ScalarType)> =
            SCALAR_TYPES.iter().map(|t| (oid(t.typname), t)).collect();
        let elements: Vec<i64> = ARRAY_ELEMENTS.iter().map(|name| oid(name)).collect();
        let mut generator = Generator {
            r: Lcg(seed),
            wrong_args,
            use_columns: true,
            alias: None,
            select_list_names: Vec::new(),
            select_list_length: 0,
            row_type: 0,
            row_array_type: 0,
            catalog,
            types,
            elements,
            columns: Vec::new(),
            overloads: Vec::new(),
            calls: 0,
            leaves: 0,
        };
        generator.columns = generator.column_specs();
        generator.overloads = generator.instantiable_overloads(executes);
        generator
    }

    fn column_specs(&self) -> Vec<ColumnSpec> {
        let collation_of = |oid: i64| self.catalog.pg_type(oid).map_or(0, |row| row.collation);
        let mut columns = Vec::new();
        for (oid, t) in &self.types {
            let typmod = match t.typname {
                "bpchar" => 5,
                "bit" => 1,
                _ => -1,
            };
            columns.push(ColumnSpec {
                name: format!("c_{}", t.typname),
                sql_type: t.sql_name.to_string(),
                type_id: *oid,
                typmod,
                collation: collation_of(*oid),
            });
        }
        for element in &self.elements {
            let array = self.array_type_of(*element);
            let name = self.type_name(array).expect("an array type");
            let element_name = self.type_name(*element).expect("an element type");
            columns.push(ColumnSpec {
                name: format!("c_{}_array", element_name.replace(' ', "_")),
                sql_type: name,
                type_id: array,
                typmod: -1,
                collation: collation_of(array),
            });
        }
        let text = self.type_oid("text");
        let varchar = self.type_oid("varchar");
        let numeric = self.type_oid("numeric");
        let timestamp = self.type_oid("timestamp");
        let int4 = self.type_oid("int4");
        let mut extra = |name: &str, sql: &str, type_id: i64, typmod: i32, collation: i64| {
            columns.push(ColumnSpec {
                name: name.to_string(),
                sql_type: sql.to_string(),
                type_id,
                typmod,
                collation,
            })
        };
        extra("c_text_c", "text COLLATE \"C\"", text, -1, 950);
        extra("c_text_posix", "text COLLATE \"POSIX\"", text, -1, 951);
        extra(
            "c_varchar5",
            "varchar(5)",
            varchar,
            9,
            collation_of(varchar),
        );
        extra("c_numeric62", "numeric(6,2)", numeric, 393222, 0);
        extra("c_timestamp2", "timestamp(2)", timestamp, 2, 0);
        extra("Odd Col", "integer", int4, -1, 0);
        extra("select", "text", text, -1, collation_of(text));
        columns
    }

    fn type_oid(&self, name: &str) -> i64 {
        self.catalog.pg_type_oid(name).expect("a built-in type")
    }

    pub fn relation(&self, alias: Option<&str>) -> Relation {
        Relation {
            name: "ty".to_string(),
            type_id: self.row_type,
            array_type_id: self.row_array_type,
            primary_key: Vec::new(),
            alias: alias.map(str::to_string),
            columns: self
                .columns
                .iter()
                .map(|spec| Column {
                    name: spec.name.clone(),
                    type_id: spec.type_id,
                    typmod: spec.typmod,
                    collation: spec.collation,
                })
                .collect(),
        }
    }

    pub fn create_table_sql(&self) -> String {
        let columns: Vec<String> = self
            .columns
            .iter()
            .map(|spec| format!("{} {}", quote(&spec.name), spec.sql_type))
            .collect();
        format!("CREATE TEMP TABLE ty ({})", columns.join(", "))
    }

    /// The table of the case, under a name that the query gives it, and its `FROM` clause.
    pub fn begin_case(&mut self, with_from: bool) -> Case {
        self.use_columns = with_from;
        let alias = if with_from && self.r.one_in(3) {
            Some(
                self.r
                    .pick(&["a", "ty", "T", "\"Q q\"", "\"select\""])
                    .to_string(),
            )
        } else {
            None
        };
        self.alias.clone_from(&alias);
        let refname = alias.as_deref().map(unquote);
        let mut from = match (&alias, with_from) {
            (_, false) => String::new(),
            (Some(alias), true) => format!(" FROM ty AS {alias}"),
            (None, true) => " FROM ty".to_string(),
        };
        let mut relations = vec![self.relation(refname.as_deref())];
        if with_from && self.r.one_in(10) {
            let second = match self.r.below(3) {
                0 => None,
                1 => Some("ty"),
                _ => Some(*self.r.pick(&["b", "\"Other\"", "a"])),
            };
            match second {
                Some(name) => from.push_str(&format!(", ty AS {name}")),
                None => from.push_str(", ty"),
            }
            relations.push(self.relation(second.map(unquote).as_deref()));
        }
        Case { relations, from }
    }

    /// The items of a select list, each with an optional name.
    pub fn target_list(&mut self) -> String {
        let count = match self.r.below(10) {
            0..=4 => 1,
            5..=7 => 2,
            8 => 3,
            _ => 4 + self.r.below(3),
        };
        self.select_list_names.clear();
        self.select_list_length = count;
        let items: Vec<String> = (0..count)
            .map(|_| {
                let expression = self.expression();
                if self.r.one_in(3) {
                    let name = *self.r.pick(OUTPUT_NAMES);
                    self.select_list_names.push(name);
                    format!("{expression} AS {name}")
                } else {
                    expression
                }
            })
            .collect();
        items.join(", ")
    }

    /// `DISTINCT` or `DISTINCT ON (...)` with a trailing space, or nothing.
    pub fn distinct_prefix(&mut self) -> String {
        match self.r.below(20) {
            0 | 1 => "DISTINCT ".to_string(),
            2 => {
                let key = self.sort_key();
                format!("DISTINCT ON ({key}) ")
            }
            _ => String::new(),
        }
    }

    /// The `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, `OFFSET` and `LIMIT` clauses that follow the select list of the
    /// last `target_list`.
    pub fn query_tail(&mut self) -> String {
        let mut tail = String::new();
        if self.r.one_in(6) {
            let any = self.random_type();
            tail.push_str(&format!(" WHERE {}", self.condition(any, 2)));
        }
        if self.r.one_in(8) {
            let keys = 1 + self.r.below(2);
            let items: Vec<String> = (0..keys).map(|_| self.sort_key()).collect();
            let list = items.join(", ");
            match self.r.below(8) {
                0 => tail.push_str(&format!(" GROUP BY ROLLUP ({list})")),
                1 => tail.push_str(&format!(" GROUP BY CUBE ({list})")),
                2 => tail.push_str(&format!(" GROUP BY GROUPING SETS (({list}), ())")),
                3 => {
                    let other = self.sort_key();
                    tail.push_str(&format!(" GROUP BY GROUPING SETS (({list}), ({other}))"));
                }
                _ => tail.push_str(&format!(" GROUP BY {list}")),
            }
            if self.r.one_in(3) {
                let any = self.random_type();
                tail.push_str(&format!(" HAVING {}", self.condition(any, 2)));
            }
        } else if self.r.one_in(40) {
            let any = self.random_type();
            tail.push_str(&format!(" HAVING {}", self.condition(any, 2)));
        }
        if self.r.one_in(5) {
            let keys = 1 + self.r.below(2);
            let items: Vec<String> = (0..keys)
                .map(|_| {
                    let key = self.sort_key();
                    let direction = *self.r.pick(&[
                        "",
                        "",
                        " ASC",
                        " DESC",
                        " NULLS FIRST",
                        " NULLS LAST",
                        " DESC NULLS FIRST",
                        " USING <",
                        " USING >",
                    ]);
                    format!("{key}{direction}")
                })
                .collect();
            tail.push_str(&format!(" ORDER BY {}", items.join(", ")));
        }
        if self.r.one_in(10) {
            tail.push_str(&format!(" OFFSET {}", self.limit_value()));
        }
        if self.r.one_in(10) {
            match self.r.below(4) {
                0 => tail.push_str(" LIMIT ALL"),
                1 => tail.push_str(&format!(" FETCH FIRST {} ROWS ONLY", self.limit_value())),
                2 => tail.push_str(&format!(
                    " FETCH FIRST {} ROWS WITH TIES",
                    self.limit_value()
                )),
                _ => tail.push_str(&format!(" LIMIT {}", self.limit_value())),
            }
        }
        tail
    }

    /// An `ORDER BY` or `DISTINCT ON` item: a position, an output name, or an expression.
    fn sort_key(&mut self) -> String {
        match self.r.below(4) {
            0 => (1 + self.r.below(self.select_list_length + 1)).to_string(),
            1 if !self.select_list_names.is_empty() => {
                (*self.r.pick(&self.select_list_names.clone())).to_string()
            }
            1 => (*self.r.pick(OUTPUT_NAMES)).to_string(),
            _ => {
                let oid = self.random_type();
                self.expr_of(oid, 2)
            }
        }
    }

    fn limit_value(&mut self) -> String {
        match self.r.below(6) {
            0 => self.expression(),
            1 => "NULL".to_string(),
            2 => "(SELECT 1)".to_string(),
            _ => self.r.below(100).to_string(),
        }
    }

    pub fn expression(&mut self) -> String {
        match self.r.below(10) {
            0 => {
                let oid = self.r.pick(&self.types.clone()).0;
                self.expr_of(oid, 3)
            }
            1 | 2 => {
                let any = self.random_type();
                self.condition(any, 2)
            }
            5 if self.r.one_in(4) => {
                let name = if self.r.one_in(2) {
                    "int2vector"
                } else {
                    "oidvector"
                };
                let vector = self.type_oid(name);
                let operand = self.expr_of(vector, 1);
                let bound = *self.r.pick(&["0:1", "1", "0", "1:2", ":1"]);
                format!("(({operand})[{bound}])")
            }
            3 | 4 => {
                let oid = self.r.pick(&self.types.clone()).0;
                self.shape_of_any(oid, 2)
            }
            _ => {
                let mut overload = self.r.pick(&self.overloads.clone()).clone();
                while overload.kind == 'a' && !self.r.one_in(8) {
                    overload = self.r.pick(&self.overloads.clone()).clone();
                }
                self.call(&overload, 2)
                    .unwrap_or_else(|| self.leaf_of_random())
            }
        }
    }

    fn array_type_of(&self, element: i64) -> i64 {
        self.catalog
            .pg_type(element)
            .map_or(0, |row| row.array_type)
    }

    fn type_name(&self, oid: i64) -> Option<String> {
        if let Some((_, t)) = self.types.iter().find(|(o, _)| *o == oid) {
            return Some(t.sql_name.to_string());
        }
        let element = self
            .elements
            .iter()
            .find(|&&e| self.array_type_of(e) == oid)?;
        Some(format!("{}[]", self.type_name(*element)?))
    }

    fn is_array(&self, oid: i64) -> Option<i64> {
        self.elements
            .iter()
            .copied()
            .find(|&e| self.array_type_of(e) == oid)
    }

    fn leaf_of_random(&mut self) -> String {
        let (oid, _) = *self.r.pick(&self.types.clone());
        self.leaf_of(oid)
    }

    fn column_ref(&mut self, spec: &ColumnSpec) -> String {
        let name = quote(&spec.name);
        match (&self.alias, self.r.below(6)) {
            (None, 0) => format!("ty.{name}"),
            (Some(alias), 0) => format!("{alias}.{name}"),
            (Some(_), 1) if self.wrong_args => format!("ty.{name}"),
            (None, 1) if self.wrong_args => format!("nope.{name}"),
            _ => name,
        }
    }

    fn leaf_of(&mut self, oid: i64) -> String {
        self.leaves += 1;
        if self.use_columns && self.r.one_in(3) {
            let candidates: Vec<ColumnSpec> = self
                .columns
                .iter()
                .filter(|c| c.type_id == oid)
                .cloned()
                .collect();
            if !candidates.is_empty() {
                let spec = self.r.pick(&candidates).clone();
                return self.column_ref(&spec);
            }
        }
        if self.r.one_in(30) {
            let number = 1 + self.r.below(3);
            let name = self.type_name(oid);
            return match (self.r.below(4), name) {
                (0, _) | (_, None) => format!("${number}"),
                (1, Some(name)) => format!("${number}::{name}"),
                (2, Some(name)) => format!("CAST(${number} AS {name})"),
                (_, Some(name)) => format!("(${number})::{name}"),
            };
        }
        if let Some(element) = self.is_array(oid) {
            let name = self.type_name(oid).expect("an array of an element");
            return match self.r.below(6) {
                0 => format!("NULL::{name}"),
                1 => format!("ARRAY[]::{name}"),
                2 => format!("ARRAY[{}]::{name}", self.leaf_of(element)),
                3 => format!(
                    "ARRAY[ARRAY[{}], ARRAY[{}]]::{name}",
                    self.leaf_of(element),
                    self.leaf_of(element)
                ),
                _ => format!(
                    "ARRAY[{}, {}]::{name}",
                    self.leaf_of(element),
                    self.leaf_of(element)
                ),
            };
        }
        let t = self.types.iter().find(|(o, _)| *o == oid).map(|(_, t)| *t);
        let Some(t) = t else {
            return "NULL".to_string();
        };
        let literal = *self.r.pick(t.literals);
        if self.wrong_args && self.r.one_in(40) {
            return (*self.r.pick(BAD_LITERALS)).to_string();
        }
        match self.r.below(14) {
            0 => format!("NULL::{}", t.sql_name),
            1 => "NULL".to_string(),
            2 => format!("CAST({literal} AS {})", t.sql_name),
            3 if literal.starts_with('\'')
                && !t.sql_name.contains(' ')
                && !t.sql_name.contains('"') =>
            {
                format!("{} {literal}", t.sql_name)
            }
            4 if matches!(t.typname, "int4" | "int8" | "numeric" | "float8") => {
                (*self.r.pick(NUMBERS)).to_string()
            }
            5 if matches!(t.typname, "text" | "name" | "bit" | "varbit" | "bytea") => {
                (*self.r.pick(STRING_FORMS)).to_string()
            }
            6 if t.typname == "bool" => {
                (*self
                    .r
                    .pick(&["true", "false", "TRUE", "NOT TRUE", "NULL::boolean"]))
                .to_string()
            }
            _ => format!("({literal})::{}", t.sql_name),
        }
    }

    fn unknown_literal_of(&mut self, oid: i64) -> Option<String> {
        let (_, t) = self.types.iter().find(|(o, _)| *o == oid)?;
        let literal = *self.r.pick(t.literals);
        (literal.starts_with('\'') || literal.starts_with("B'")).then(|| literal.to_string())
    }

    fn expr_of(&mut self, oid: i64, depth: u32) -> String {
        if depth > 0 && self.r.one_in(3) {
            let candidates: Vec<Overload> = self
                .overloads
                .iter()
                .filter(|o| o.result == oid)
                .cloned()
                .collect();
            if !candidates.is_empty() {
                let overload = self.r.pick(&candidates).clone();
                if let Some(call) = self.call(&overload, depth - 1) {
                    return call;
                }
            }
        }
        if depth > 0 && self.r.one_in(4) {
            if let Some(shape) = self.shape_of(oid, depth - 1) {
                return shape;
            }
        }
        if self.wrong_args && self.r.one_in(8) {
            if let Some(literal) = self.unknown_literal_of(oid) {
                return literal;
            }
        }
        self.leaf_of(oid)
    }

    fn shape_of_any(&mut self, oid: i64, depth: u32) -> String {
        self.shape_of(oid, depth)
            .unwrap_or_else(|| self.leaf_of(oid))
    }

    fn random_type(&mut self) -> i64 {
        self.r.pick(&self.types.clone()).0
    }

    fn shape_of(&mut self, oid: i64, depth: u32) -> Option<String> {
        let name = self.type_name(oid)?;
        let any = self.random_type();
        if oid == 16 && self.r.one_in(2) {
            return Some(self.condition(any, depth));
        }
        if self.r.one_in(12) {
            return Some(self.syntax_function(oid, depth));
        }
        let a = self.expr_of(oid, depth);
        let b = self.expr_of(oid, depth);
        let p = self.expr_of(16, depth);
        Some(match self.r.below(22) {
            0 => format!("(CASE WHEN {p} THEN {a} ELSE {b} END)"),
            1 => format!("(CASE WHEN {p} THEN {a} END)"),
            2 => {
                let x = self.expr_of(any, depth);
                let y = self.expr_of(any, depth);
                format!("(CASE {x} WHEN {y} THEN {a} ELSE {b} END)")
            }
            3 => format!("COALESCE({a}, {b})"),
            4 => format!("GREATEST({a}, {b})"),
            5 => format!("LEAST({a}, {b}, {})", self.expr_of(oid, depth)),
            6 => format!("NULLIF({a}, {b})"),
            7 => format!("(SELECT {a})"),
            8 => {
                let collation = *self.r.pick(COLLATIONS);
                if self.is_collatable(oid) || self.r.one_in(8) {
                    format!("({a} COLLATE \"{collation}\")")
                } else {
                    let text = self.type_oid("text");
                    let left = self.expr_of(text, depth);
                    let right = self.expr_of(text, depth);
                    let column = *self.r.pick(&["c_text_c", "c_text_posix"]);
                    let outer = *self.r.pick(&["", " COLLATE \"C\"", " COLLATE \"POSIX\""]);
                    match self.r.below(4) {
                        0 => format!("({column} || {left}{outer})"),
                        1 => format!("(c_text_c || c_text_posix{outer})"),
                        2 => format!("COALESCE(c_text_c, c_text_posix{outer})"),
                        _ => format!(
                            "(CASE WHEN {} THEN c_text_c ELSE {right} END{outer})",
                            self.expr_of(16, depth)
                        ),
                    }
                }
            }
            9 => self.deep_case(oid, 6),
            10 => {
                let element = self.is_array(oid)?;
                let array = self.expr_of(oid, depth);
                let _ = element;
                format!("({array})[1]")
            }
            11 => {
                let array = self.array_of(oid)?;
                let bound = *self
                    .r
                    .pick(&["1", "2", "1:2", ":2", "1:", "0", "NULL", "'x'"]);
                format!("({array})[{bound}]")
            }
            12 => (*self.r.pick(SQL_VALUE_FUNCTIONS)).to_string(),
            13 => {
                let other = self.cast_source(oid);
                let target = self.cast_target(&name);
                let source = self.expr_of(other, depth);
                if self.r.one_in(2) {
                    format!("CAST({source} AS {target})")
                } else {
                    format!("(({source})::{target})")
                }
            }
            14 => format!("((ARRAY[{a}])::{name}[])"),
            15 => {
                let field = *self.r.pick(&["f1", "f2", "f3", "F1", "\"f1\""]);
                format!("(ROW({a}, {b})).{field}")
            }
            16 => {
                let field = *self.r.pick(&["f1", "f2", "f3"]);
                format!("{field}(ROW({a}, {b}))")
            }
            17 => {
                let element = self.is_array(oid)?;
                let inner = self.expr_of(element, depth);
                format!("ARRAY(SELECT {inner})")
            }
            18 => {
                let function = *self.r.pick(&[
                    "abs",
                    "lower",
                    "length",
                    "text",
                    "int4",
                    "varchar",
                    "count",
                    "f1",
                    "pg_typeof",
                ]);
                format!("(({a}).{function})")
            }
            19 => {
                let container = *self.r.pick(&[
                    "jsonb",
                    "name",
                    "point",
                    "box",
                    "int2vector",
                    "oidvector",
                    "text",
                    "json",
                ]);
                let container_oid = self.type_oid(container);
                let container_expr = self.expr_of(container_oid, depth);
                let bound = *self.r.pick(&[
                    "'a'",
                    "1",
                    "0",
                    "1.5",
                    "true",
                    "NULL",
                    "1:2",
                    ":1",
                    "'1'",
                    "'a'::varchar",
                    "1::int2",
                    "1::bigint",
                    "now()",
                    "'a' COLLATE \"C\"",
                ]);
                format!("(({container_expr})[{bound}])")
            }
            20 => {
                let left = self.expr_of(any, depth);
                let right = self.expr_of(any, depth);
                format!("(SELECT ROW({left}, {right}))")
            }
            _ if self.r.one_in(4) => format!("ROW({a}, {b})"),
            _ => format!("COALESCE({a}, {b})"),
        })
    }

    /// The text with one character deleted, doubled, swapped with the next, or with a punctuation
    /// mark inserted.
    pub fn mutate(&mut self, text: &str) -> String {
        let mut chars: Vec<char> = text.chars().collect();
        if chars.len() < 2 {
            return text.to_string();
        }
        let at = self.r.below(chars.len() - 1);
        match self.r.below(4) {
            0 => {
                chars.remove(at);
            }
            1 => chars.insert(at, chars[at]),
            2 => chars.swap(at, at + 1),
            _ => chars.insert(
                at,
                *self.r.pick(&[')', '(', ',', '\'', '"', ';', ':', '.', '*']),
            ),
        }
        chars.into_iter().collect()
    }

    fn is_collatable(&self, oid: i64) -> bool {
        self.catalog
            .pg_type(oid)
            .is_some_and(|row| row.collation != 0)
    }

    fn array_of(&mut self, oid: i64) -> Option<String> {
        let array = self.array_type_of(oid);
        self.is_array(array)?;
        Some(self.expr_of(array, 1))
    }

    fn cast_source(&mut self, oid: i64) -> i64 {
        match self.r.below(4) {
            0 | 1 => oid,
            2 => {
                if let Some(element) = self.is_array(oid) {
                    let other = *self.r.pick(&self.elements.clone());
                    let _ = element;
                    self.array_type_of(other)
                } else {
                    self.random_type()
                }
            }
            _ => self.random_type(),
        }
    }

    fn cast_target(&mut self, name: &str) -> String {
        let valid: &[&str] = match name {
            "numeric" => &[
                "numeric(6, 2)",
                "numeric(6)",
                "numeric(30, 10)",
                "numeric(3, -2)",
            ],
            "character varying" => &[
                "character varying(4)",
                "varchar(30)",
                "character varying(1)",
            ],
            "character" => &["character(3)", "char(1)", "character(20)"],
            "timestamp without time zone" => &[
                "timestamp(2)",
                "timestamp(0) without time zone",
                "timestamp(6)",
            ],
            "timestamp with time zone" => &["timestamp(3) with time zone", "timestamptz(0)"],
            "time without time zone" => &["time(1)", "time(0)", "time(6)"],
            "time with time zone" => &["time(3) with time zone", "timetz(0)"],
            "interval" => &[
                "interval(3)",
                "interval second(2)",
                "interval year to month",
                "interval day to second(1)",
                "interval hour to minute",
                "interval month",
            ],
            "bit" => &["bit(3)", "bit(1)"],
            "bit varying" => &["bit varying(2)", "varbit(5)"],
            "real" | "double precision" => &["float(10)", "float(30)", "float(53)"],
            _ => &[],
        };
        if !valid.is_empty() && !self.r.one_in(5) {
            return (*self.r.pick(valid)).to_string();
        }
        if self.r.one_in(3) {
            (*self.r.pick(TYPMOD_TYPES)).to_string()
        } else {
            name.to_string()
        }
    }

    fn condition(&mut self, any: i64, depth: u32) -> String {
        let a = self.expr_of(any, depth);
        let b = self.expr_of(any, depth);
        let c = self.expr_of(any, depth);
        let p = self.expr_of(16, depth);
        let q = self.expr_of(16, depth);
        let operator = *self
            .r
            .pick(&["=", "<>", "<", "<=", ">", ">=", "!=", "~~", "||"]);
        match self.r.below(36) {
            0 => format!("({a} IS NULL)"),
            1 => format!("({a} IS NOT NULL)"),
            2 => format!("({a} BETWEEN {b} AND {c})"),
            3 => format!("({a} NOT BETWEEN {b} AND {c})"),
            4 => format!("({a} BETWEEN SYMMETRIC {b} AND {c})"),
            5 => format!("({a} IN ({b}, {c}))"),
            6 => format!("({a} NOT IN ({b}, {c}))"),
            7 => format!("(NOT {p})"),
            8 => format!("({p} AND {q})"),
            9 => format!("({p} OR {q})"),
            10 => format!("({a} IS DISTINCT FROM {b})"),
            11 => format!("({a} IS NOT DISTINCT FROM {b})"),
            12 => format!("({a} {operator} ANY (ARRAY[{b}, {c}]))"),
            13 => format!("({a} {operator} ALL (ARRAY[{b}, {c}]))"),
            14 => format!("({p} IS TRUE)"),
            15 => format!("({p} IS NOT TRUE)"),
            16 => format!("({p} IS FALSE)"),
            17 => format!("({p} IS UNKNOWN)"),
            18 => format!("({p} IS NOT UNKNOWN)"),
            19 => {
                let t = self.expr_of(self.type_oid("text"), depth);
                let u = self.expr_of(self.type_oid("text"), depth);
                let form = *self.r.pick(&[
                    "LIKE",
                    "NOT LIKE",
                    "ILIKE",
                    "NOT ILIKE",
                    "SIMILAR TO",
                    "NOT SIMILAR TO",
                ]);
                format!("({t} {form} {u})")
            }
            20 => format!("(EXISTS (SELECT {a}))"),
            21 => format!("(({a}, {b}) = ({c}, {a}))"),
            22 => format!("(({a}, {b}) < ({c}, {a}))"),
            23 => format!("({a} = (SELECT {b}))"),
            24 => format!("({a} IN (SELECT {b}))"),
            25 => {
                let element = self.type_name(any).unwrap_or_default();
                format!("({a} {operator} ANY ((SELECT ARRAY[{b}])::{element}[]))")
            }
            26 => format!("(({a}, {b}) {operator} (SELECT {c}, {a}))"),
            27 => format!("(({a}, {b}) IN (SELECT {c}, {a}))"),
            28 => format!("({a} {operator} ANY (SELECT {b}))"),
            29 => format!("({a} {operator} ALL (SELECT {b}))"),
            30 => format!("(ROW({a}, {b}) IS NOT NULL)"),
            31 => format!("(({a}, {b}) IS DISTINCT FROM ({c}, {a}))"),
            32 => format!("(({a}, {b}) IN (({c}, {a}), ({a}, {b})))"),
            33 => format!("(({a}, {b}) {operator} ({c}, {a}, {b}))"),
            34 => format!("(({a}, {b}) {operator} ANY (SELECT {c}))"),
            35 => format!("({a} NOT IN (SELECT {b}, {c}))"),
            _ => format!("({a} {operator} {b})"),
        }
    }

    fn deep_case(&mut self, oid: i64, depth: u32) -> String {
        let mut text = self.leaf_of(oid);
        for _ in 0..depth {
            let p = self.leaf_of(16);
            let other = self.leaf_of(oid);
            text = format!("(CASE WHEN {p} THEN {text} ELSE {other} END)");
        }
        text
    }

    fn syntax_function(&mut self, oid: i64, depth: u32) -> String {
        let text = self.type_oid("text");
        let timestamp = self.type_oid("timestamp");
        let timestamptz = self.type_oid("timestamptz");
        let int4 = self.type_oid("int4");
        let s = self.expr_of(text, depth);
        let t = self.expr_of(text, depth);
        let i = self.expr_of(int4, depth);
        let ts = self.expr_of(timestamp, depth);
        let tstz = self.expr_of(timestamptz, depth);
        let _ = oid;
        match self.r.below(16) {
            0 => {
                let field = *self
                    .r
                    .pick(&["year", "epoch", "dow", "hour", "'x'", "century"]);
                format!("EXTRACT({field} FROM {ts})")
            }
            1 => format!("TRIM(BOTH {t} FROM {s})"),
            2 => format!("TRIM({s})"),
            3 => format!("TRIM(LEADING FROM {s})"),
            4 => format!("SUBSTRING({s} FROM {i} FOR {i})"),
            5 => format!("SUBSTRING({s} FROM {i})"),
            6 => format!("SUBSTRING({s} SIMILAR {t} ESCAPE {t})"),
            7 => format!("POSITION({t} IN {s})"),
            8 => format!("OVERLAY({s} PLACING {t} FROM {i} FOR {i})"),
            9 => format!("({ts} AT TIME ZONE {t})"),
            10 => format!("({tstz} AT LOCAL)"),
            11 => format!("(({ts}, {ts}) OVERLAPS ({ts}, {ts}))"),
            12 => format!("NORMALIZE({s})"),
            13 => format!("({s} IS NORMALIZED)"),
            14 => format!("(COLLATION FOR ({s}))"),
            _ => "SYSTEM_USER".to_string(),
        }
    }

    fn call(&mut self, overload: &Overload, depth: u32) -> Option<String> {
        self.calls += 1;
        let mut element = None;
        let mut args = Vec::new();
        for &param in &overload.args {
            let oid = self.concrete(param, &mut element)?;
            let oid = if self.wrong_args && self.r.one_in(6) {
                self.random_type()
            } else {
                oid
            };
            args.push(self.expr_of(oid, depth));
        }
        if overload.variadic && self.r.one_in(2) {
            let last = args.last().cloned().unwrap_or_default();
            args.push(last);
        }
        if self.wrong_args && self.r.one_in(10) {
            if self.r.one_in(2) && !args.is_empty() {
                args.pop();
            } else {
                let extra = self.leaf_of_random();
                args.push(extra);
            }
        }
        if overload.operator {
            return match args.as_slice() {
                [only] => Some(self.prefix_operator(overload.name, only)),
                [left, right] => Some(self.binary_operator(overload.name, left, right)),
                _ => None,
            };
        }
        let name = overload.name;
        let (distinct, within_group_split, order_by, filter, over) =
            self.call_modifiers(overload, depth);
        let argument_text = match within_group_split {
            Some(direct) if direct <= args.len() => {
                let aggregated = args.split_off(direct);
                let sort = self.sort_items(&aggregated);
                let direct_text = args.join(", ");
                return Some(format!(
                    "{}({direct_text}) WITHIN GROUP (ORDER BY {sort}){filter}{over}",
                    self.qualified_name(name)
                ));
            }
            _ => args.join(", "),
        };
        let modifiers = format!("{filter}{over}");
        Some(match self.r.below(3) {
            0 => format!(
                "{}({distinct}{argument_text}{order_by}){modifiers}",
                self.name_form(name)
            ),
            _ => format!(
                "{}({distinct}{argument_text}{order_by}){modifiers}",
                self.qualified_name(name)
            ),
        })
    }

    fn qualified_name(&mut self, name: &str) -> String {
        let schema = if self.wrong_args && self.r.one_in(8) {
            *self.r.pick(&[
                "public",
                "pg_temp",
                "pg_toast",
                "nope",
                "pg_cattalog",
                "postgres.pg_catalog",
                "other.pg_catalog",
                "a.b.pg_catalog",
            ])
        } else {
            "pg_catalog"
        };
        format!("{schema}.\"{name}\"")
    }

    /// The `DISTINCT`, the split into direct arguments for `WITHIN GROUP`, the `ORDER BY`, the
    /// `FILTER` and the `OVER` of a call of an aggregate or a window function.
    fn call_modifiers(
        &mut self,
        overload: &Overload,
        depth: u32,
    ) -> (String, Option<usize>, String, String, String) {
        let (mut distinct, mut split, mut order_by, mut filter, mut over) = (
            String::new(),
            None,
            String::new(),
            String::new(),
            String::new(),
        );
        if overload.operator || !matches!(overload.kind, 'a' | 'w') {
            return (distinct, split, order_by, filter, over);
        }
        let aggregate = turso_pg_catalog::PgAggregate::by_aggfnoid(overload.oid);
        if overload.kind == 'a' {
            if let Some(aggregate) = aggregate {
                if matches!(aggregate.aggkind, 'o' | 'h') && !self.r.one_in(10) {
                    split = Some(
                        usize::try_from(aggregate.aggnumdirectargs)
                            .expect("a count of direct arguments"),
                    );
                } else if self.r.one_in(12) {
                    split = Some(self.r.below(3));
                }
            }
            if split.is_none() && self.r.one_in(6) {
                distinct = "DISTINCT ".to_string();
            }
            if split.is_none() && self.r.one_in(6) {
                let any = self.random_type();
                let key = self.expr_of(any, depth);
                order_by = format!(" ORDER BY {}", self.sort_items(&[key]));
            }
            if self.r.one_in(6) {
                let condition = self.expr_of(16, depth);
                filter = format!(" FILTER (WHERE {condition})");
            }
        }
        let wants_over = overload.kind == 'w' && !self.r.one_in(10) || self.r.one_in(10);
        if wants_over {
            over = self.over_clause(depth);
        }
        (distinct, split, order_by, filter, over)
    }

    fn sort_items(&mut self, keys: &[String]) -> String {
        let mut items = Vec::new();
        for key in keys {
            let direction = *self.r.pick(&[
                "",
                "",
                "",
                " ASC",
                " DESC",
                " NULLS FIRST",
                " NULLS LAST",
                " DESC NULLS FIRST",
                " USING <",
                " USING >",
                " USING =",
                " USING ~<~",
            ]);
            items.push(format!("{key}{direction}"));
        }
        items.join(", ")
    }

    fn over_clause(&mut self, depth: u32) -> String {
        let mut parts = Vec::new();
        if self.r.one_in(3) {
            let any = self.random_type();
            parts.push(format!("PARTITION BY {}", self.expr_of(any, depth)));
        }
        if self.r.one_in(3) {
            let any = self.random_type();
            let key = self.expr_of(any, depth);
            parts.push(format!("ORDER BY {}", self.sort_items(&[key])));
        }
        if self.r.one_in(4) {
            let unit = *self.r.pick(&["ROWS", "RANGE", "GROUPS"]);
            let start = *self.r.pick(&[
                "UNBOUNDED PRECEDING",
                "CURRENT ROW",
                "1 PRECEDING",
                "1 FOLLOWING",
                "UNBOUNDED FOLLOWING",
                "'1 day' PRECEDING",
            ]);
            let frame = if self.r.one_in(2) {
                let end = *self.r.pick(&[
                    "UNBOUNDED FOLLOWING",
                    "CURRENT ROW",
                    "1 FOLLOWING",
                    "1 PRECEDING",
                    "UNBOUNDED PRECEDING",
                ]);
                format!("{unit} BETWEEN {start} AND {end}")
            } else {
                format!("{unit} {start}")
            };
            let exclusion = *self
                .r
                .pick(&["", "", " EXCLUDE CURRENT ROW", " EXCLUDE TIES"]);
            parts.push(format!("{frame}{exclusion}"));
        }
        format!(" OVER ({})", parts.join(" "))
    }

    fn name_form(&mut self, name: &str) -> String {
        let plain = name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
        if plain && self.r.one_in(3) {
            name.to_uppercase()
        } else {
            format!("\"{name}\"")
        }
    }

    fn operator_schema(&mut self) -> &'static str {
        const SCHEMAS: &[&str] = &[
            "public",
            "pg_temp",
            "nope",
            "postgres.pg_catalog",
            "other.pg_catalog",
        ];
        if self.wrong_args && self.r.one_in(8) {
            let picked = self.r.pick(SCHEMAS);
            picked
        } else {
            "pg_catalog"
        }
    }

    fn prefix_operator(&mut self, name: &str, operand: &str) -> String {
        if self.r.one_in(2) {
            let schema = self.operator_schema();
            format!("(OPERATOR({schema}.{name}) {operand})")
        } else {
            format!("({name} {operand})")
        }
    }

    fn binary_operator(&mut self, name: &str, left: &str, right: &str) -> String {
        if self.r.one_in(2) {
            let schema = self.operator_schema();
            format!("({left} OPERATOR({schema}.{name}) {right})")
        } else {
            format!("({left} {name} {right})")
        }
    }

    fn concrete(&mut self, param: i64, element: &mut Option<i64>) -> Option<i64> {
        if self.type_name(param).is_some() {
            return Some(param);
        }
        let family = match param {
            2283 | 2776 | 5077 | 5079 => false,
            2277 | 5078 => true,
            _ => return None,
        };
        let chosen = *element.get_or_insert_with(|| *self.r.pick(&self.elements.clone()));
        Some(if family {
            self.array_type_of(chosen)
        } else {
            chosen
        })
    }

    /// The functions and operators of pg_catalog whose parameters the generator can fill.
    fn instantiable_overloads(&self, executes: bool) -> Vec<Overload> {
        let mut overloads = Vec::new();
        for row in PG_PROC.iter().filter(|row| is_candidate(row, executes)) {
            overloads.push(Overload {
                oid: row.oid,
                name: row.proname,
                args: row.proargtypes.iter().map(|&t| i64::from(t)).collect(),
                result: i64::from(row.prorettype),
                operator: false,
                variadic: row.provariadic != 0,
                kind: row.prokind,
            });
        }
        for row in PG_OPERATOR
            .iter()
            .filter(|row| operator_is_candidate(row, executes))
        {
            let args = [row.oprleft, row.oprright]
                .into_iter()
                .filter(|&t| t != 0)
                .map(i64::from)
                .collect();
            overloads.push(Overload {
                oid: 0,
                name: row.oprname,
                args,
                result: i64::from(row.oprresult),
                operator: true,
                variadic: false,
                kind: 'f',
            });
        }
        let fillable = |overload: &Overload| {
            overload.args.iter().all(|&param| {
                self.type_name(param).is_some()
                    || matches!(param, 2283 | 2776 | 5077 | 5079 | 2277 | 5078)
            })
        };
        overloads.retain(fillable);
        overloads
    }
}

fn quote(name: &str) -> String {
    let plain = !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        && name != "select";
    if plain {
        name.to_string()
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    }
}

fn unquote(name: &str) -> String {
    match name.strip_prefix('"').and_then(|n| n.strip_suffix('"')) {
        Some(inner) => inner.replace("\"\"", "\""),
        None => name.to_lowercase(),
    }
}

const SIDE_EFFECTS: &[&str] = &[
    "nextval",
    "setval",
    "currval",
    "set_config",
    "lo_import",
    "lo_export",
    "lo_unlink",
    "lo_create",
    "lo_creat",
    "lowrite",
    "lo_put",
    "lo_truncate",
    "pg_sleep",
    "pg_sleep_for",
    "pg_sleep_until",
    "random_normal",
    "gen_random_uuid",
    "uuidv7",
];

fn is_candidate(row: &PgProc, executes: bool) -> bool {
    row.pronamespace == 11
        && matches!(row.prokind, 'f' | 'a' | 'w')
        && (!executes || (row.provolatile != 'v' && !SIDE_EFFECTS.contains(&row.proname)))
        && row.pronargs <= if executes { 4 } else { 7 }
}

fn operator_is_candidate(row: &PgOperator, executes: bool) -> bool {
    row.oprnamespace == 11
        && PG_PROC
            .iter()
            .any(|p| p.oid == row.oprcode && (!executes || p.provolatile != 'v'))
}
