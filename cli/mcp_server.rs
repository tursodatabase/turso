use crate::app::{database_name_without_query, database_uri, quote_ident};
use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::io::{self, BufRead, BufReader, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;
use turso_core::ast::{Cmd, Stmt};
use turso_core::{
    ConnectOpts, Connection, Database, DatabaseOpts, Numeric, OpenFlags, SessionRole,
    Value as DbValue, IO,
};
use turso_parser::parser::Parser;
use turso_sqlite::SqliteDialect;

#[derive(Debug, Serialize, Deserialize)]
struct JsonRpcRequest {
    jsonrpc: String,
    id: Option<Value>,
    method: String,
    params: Option<Value>,
}

#[derive(Debug, Serialize, Deserialize)]
struct JsonRpcResponse {
    jsonrpc: String,
    id: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<JsonRpcError>,
}

#[derive(Debug, Serialize, Deserialize)]
struct JsonRpcError {
    code: i32,
    message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<Value>,
}

#[derive(Debug, Serialize, Deserialize)]
struct InitializeRequest {
    #[serde(rename = "protocolVersion")]
    protocol_version: String,
    capabilities: Value,
    #[serde(rename = "clientInfo")]
    client_info: Value,
}

#[derive(Debug, Serialize, Deserialize)]
struct CallToolRequest {
    name: String,
    arguments: Option<Value>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StmtClass {
    Select,
    Insert,
    Update,
    Delete,
    Schema,
}

impl StmtClass {
    fn of(stmt: &Stmt) -> Option<Self> {
        match stmt {
            Stmt::Select(_) => Some(Self::Select),
            Stmt::Insert { .. } => Some(Self::Insert),
            Stmt::Update(_) => Some(Self::Update),
            Stmt::Delete { .. } => Some(Self::Delete),
            Stmt::AlterTable(_)
            | Stmt::AlterType { .. }
            | Stmt::CreateIndex { .. }
            | Stmt::CreateTable { .. }
            | Stmt::CreateTrigger { .. }
            | Stmt::CreateView { .. }
            | Stmt::CreateMaterializedView { .. }
            | Stmt::CreateVirtualTable(_)
            | Stmt::CreateType { .. }
            | Stmt::CreateDomain { .. }
            | Stmt::CreateRole { .. }
            | Stmt::DropRole { .. }
            | Stmt::CreateFunction { .. }
            | Stmt::DropFunction { .. }
            | Stmt::CreateFunctionTrigger { .. }
            | Stmt::DropFunctionTrigger { .. }
            | Stmt::Grant(_)
            | Stmt::CreateSequence { .. }
            | Stmt::CreateSchema { .. }
            | Stmt::DropSchema { .. }
            | Stmt::CreatePolicy(_)
            | Stmt::DropPolicy { .. }
            | Stmt::DropIndex { .. }
            | Stmt::DropTable { .. }
            | Stmt::DropTrigger { .. }
            | Stmt::DropView { .. }
            | Stmt::DropType { .. }
            | Stmt::DropDomain { .. }
            | Stmt::DropSequence { .. }
            | Stmt::AlterSequenceOwnedBy { .. } => Some(Self::Schema),
            Stmt::Analyze { .. }
            | Stmt::Attach { .. }
            | Stmt::Begin { .. }
            | Stmt::Commit { .. }
            | Stmt::Detach { .. }
            | Stmt::Pragma { .. }
            | Stmt::Reindex { .. }
            | Stmt::Release { .. }
            | Stmt::Rollback { .. }
            | Stmt::Savepoint { .. }
            | Stmt::Vacuum { .. }
            | Stmt::Optimize { .. } => None,
        }
    }

    fn single_statement_error(self) -> &'static str {
        match self {
            Self::Select => "Only a single SELECT query is allowed",
            Self::Insert => "Only a single INSERT statement is allowed",
            Self::Update => "Only a single UPDATE statement is allowed",
            Self::Delete => "Only a single DELETE statement is allowed",
            Self::Schema => "Only a single schema modification statement is allowed",
        }
    }

    fn wrong_class_error(self) -> &'static str {
        match self {
            Self::Select => "Only SELECT queries are allowed",
            Self::Insert => "Only INSERT statements are allowed",
            Self::Update => "Only UPDATE statements are allowed",
            Self::Delete => "Only DELETE statements are allowed",
            Self::Schema => "Only CREATE, ALTER, and DROP statements are allowed",
        }
    }
}

fn query_arg(arguments: &Option<Value>) -> Result<&str, String> {
    match arguments {
        Some(args) => match args.get("query") {
            Some(Value::String(q)) => Ok(q),
            _ => Err("Missing or invalid query parameter".to_string()),
        },
        None => Err("Missing query parameter".to_string()),
    }
}

fn require_single_stmt(sql: &str, class: StmtClass) -> Result<(), String> {
    let mut parser = Parser::new(sql.as_bytes());
    let cmd = match parser.next_cmd() {
        Ok(Some(cmd)) => cmd,
        Ok(None) => return Err("No SQL statement provided".to_string()),
        Err(e) => return Err(format!("Failed to parse SQL: {e}")),
    };
    match parser.next_cmd() {
        Ok(None) => {}
        Ok(Some(_)) => return Err(class.single_statement_error().to_string()),
        Err(e) => return Err(format!("Failed to parse SQL: {e}")),
    }
    match cmd {
        Cmd::Stmt(stmt) if StmtClass::of(&stmt) == Some(class) => Ok(()),
        Cmd::Stmt(_) | Cmd::Explain(_) | Cmd::ExplainQueryPlan { .. } => {
            Err(class.wrong_class_error().to_string())
        }
    }
}

fn validated_query(arguments: &Option<Value>, class: StmtClass) -> Result<&str, String> {
    let sql = query_arg(arguments)?;
    require_single_stmt(sql, class)?;
    Ok(sql)
}

fn jsonrpc_error(id: Option<Value>, code: i32, message: &str) -> JsonRpcResponse {
    JsonRpcResponse {
        jsonrpc: "2.0".to_string(),
        id,
        result: None,
        error: Some(JsonRpcError {
            code,
            message: message.to_string(),
            data: None,
        }),
    }
}

const PARSE_ERROR: i32 = -32700;
const INVALID_REQUEST: i32 = -32600;

/// Turn one input line into a JSON-RPC request.
///
/// Malformed JSON is a Parse error (`-32700`). Well-formed JSON that does not
/// describe a request is an Invalid Request (`-32600`) that echoes the id when
/// the client supplied one, so it can pair the error with its call.
fn parse_request_line(line: &str) -> Result<JsonRpcRequest, Box<JsonRpcResponse>> {
    let value: Value = serde_json::from_str(line)
        .map_err(|_| Box::new(jsonrpc_error(None, PARSE_ERROR, "Parse error")))?;
    let id = value.get("id").cloned();
    serde_json::from_value(value)
        .map_err(|_| Box::new(jsonrpc_error(id, INVALID_REQUEST, "Invalid Request")))
}

pub struct TursoMcpServer {
    conn: Arc<Mutex<Arc<Connection>>>,
    interrupt_count: Arc<AtomicUsize>,
    current_db_path: Arc<Mutex<String>>,
    /// The options with which the `open_database` tool opens a database.
    db_opts: DatabaseOpts,
}

impl TursoMcpServer {
    /// Creates a server for the open connection `conn`. The `open_database`
    /// tool opens other databases with `db_opts`, which are usually the
    /// options that tursodb was started with.
    pub fn new(
        conn: Arc<Connection>,
        io: &dyn IO,
        db_path: String,
        interrupt_count: Arc<AtomicUsize>,
        db_opts: DatabaseOpts,
    ) -> Self {
        conn.set_load_extension_enabled(false);
        Self {
            conn: Arc::new(Mutex::new(conn)),
            interrupt_count,
            current_db_path: Arc::new(Mutex::new(reported_db_path(io, db_path))),
            db_opts,
        }
    }

    /// Turn one input line into the response that must be written to stdout.
    ///
    /// Blank lines and notifications (requests without an id) produce nothing.
    fn process_line(&self, line: &str) -> Option<JsonRpcResponse> {
        if line.trim().is_empty() {
            return None;
        }
        match parse_request_line(line) {
            Ok(request) => {
                let response = self.handle_request(request);
                // Don't send a response for notifications (when id is None)
                (response.id.is_some() || response.error.is_some()).then_some(response)
            }
            Err(response) => Some(*response),
        }
    }

    pub(crate) fn run(&self) -> Result<()> {
        let stdout = io::stdout();
        let mut stdout_lock = stdout.lock();

        // Create a channel to receive lines from stdin
        let (tx, rx) = mpsc::channel();

        // Spawn a thread to read from stdin
        thread::spawn(move || {
            let stdin = io::stdin();
            let reader = BufReader::new(stdin);

            for line in reader.lines() {
                match line {
                    Ok(line) => {
                        if tx.send(Ok(line)).is_err() {
                            break; // Main thread has dropped the receiver
                        }
                    }
                    Err(e) => {
                        let _ = tx.send(Err(e));
                        break;
                    }
                }
            }
        });

        loop {
            // Check if we've been interrupted
            if self.interrupt_count.load(Ordering::SeqCst) > 0 {
                eprintln!("MCP server interrupted, shutting down...");
                break;
            }

            // Try to receive a line with a timeout so we can check for interruption
            match rx.recv_timeout(Duration::from_millis(100)) {
                Ok(Ok(line)) => {
                    if let Some(response) = self.process_line(&line) {
                        let response_json = serde_json::to_string(&response)?;
                        writeln!(stdout_lock, "{response_json}")?;
                        stdout_lock.flush()?;
                    }
                }
                Ok(Err(_)) => {
                    // Error reading from stdin
                    break;
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    // Timeout - continue loop to check for interruption
                    continue;
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    // Stdin thread has finished (EOF)
                    break;
                }
            }
        }

        Ok(())
    }

    fn handle_request(&self, request: JsonRpcRequest) -> JsonRpcResponse {
        // Check if this is a notification (no id field means it's a notification)
        // Notifications should not receive a response according to JSON-RPC spec
        if request.id.is_none() {
            // For notifications, we return a special response that the caller should ignore
            return JsonRpcResponse {
                jsonrpc: "2.0".to_string(),
                id: None,
                result: None,
                error: None,
            };
        }

        match request.method.as_str() {
            "initialize" => self.handle_initialize(request),
            "ping" => JsonRpcResponse {
                jsonrpc: "2.0".to_string(),
                id: request.id,
                result: Some(json!({})),
                error: None,
            },
            "tools/list" => self.handle_list_tools(request),
            "tools/call" => self.handle_call_tool(request),
            _ => JsonRpcResponse {
                jsonrpc: "2.0".to_string(),
                id: request.id,
                result: None,
                error: Some(JsonRpcError {
                    code: -32601,
                    message: "Method not found".to_string(),
                    data: None,
                }),
            },
        }
    }

    fn handle_initialize(&self, request: JsonRpcRequest) -> JsonRpcResponse {
        JsonRpcResponse {
            jsonrpc: "2.0".to_string(),
            id: request.id,
            result: Some(json!({
                "protocolVersion": "2024-11-05",
                "capabilities": {
                    "tools": {}
                },
                "serverInfo": {
                    "name": "turso-mcp",
                    "version": "1.0.0"
                }
            })),
            error: None,
        }
    }

    fn handle_list_tools(&self, request: JsonRpcRequest) -> JsonRpcResponse {
        JsonRpcResponse {
            jsonrpc: "2.0".to_string(),
            id: request.id,
            result: Some(json!({
                "tools": [
                    {
                        "name": "open_database",
                        "description": "Open or create a database file. Creates parent directories if needed.",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "path": {
                                    "type": "string",
                                    "description": "Path to the database file (absolute or relative), or a file: URI. Use ':memory:' for in-memory database."
                                }
                            },
                            "required": ["path"]
                        }
                    },
                    {
                        "name": "current_database",
                        "description": "Get the path of the currently open database",
                        "inputSchema": {
                            "type": "object",
                            "properties": {},
                            "required": []
                        }
                    },
                    {
                        "name": "list_tables",
                        "description": "List all tables in the database",
                        "inputSchema": {
                            "type": "object",
                            "properties": {},
                            "required": []
                        }
                    },
                    {
                        "name": "describe_table",
                        "description": "Describe the structure of a specific table",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "table_name": {
                                    "type": "string",
                                    "description": "Name of the table to describe"
                                }
                            },
                            "required": ["table_name"]
                        }
                    },
                    {
                        "name": "execute_query",
                        "description": "Execute a read-only SELECT query",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "query": {
                                    "type": "string",
                                    "description": "The SELECT query to execute"
                                }
                            },
                            "required": ["query"]
                        }
                    },
                    {
                        "name": "insert_data",
                        "description": "Insert new data into a table",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "query": {
                                    "type": "string",
                                    "description": "The INSERT statement to execute"
                                }
                            },
                            "required": ["query"]
                        }
                    },
                    {
                        "name": "update_data",
                        "description": "Update existing data in a table",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "query": {
                                    "type": "string",
                                    "description": "The UPDATE statement to execute"
                                }
                            },
                            "required": ["query"]
                        }
                    },
                    {
                        "name": "delete_data",
                        "description": "Delete data from a table",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "query": {
                                    "type": "string",
                                    "description": "The DELETE statement to execute"
                                }
                            },
                            "required": ["query"]
                        }
                    },
                    {
                        "name": "schema_change",
                        "description": "Execute schema modification statements (CREATE TABLE, ALTER TABLE, DROP TABLE)",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "query": {
                                    "type": "string",
                                    "description": "The schema modification statement to execute"
                                }
                            },
                            "required": ["query"]
                        }
                    }
                ]
            })),
            error: None,
        }
    }

    fn handle_call_tool(&self, request: JsonRpcRequest) -> JsonRpcResponse {
        let tool_request: CallToolRequest = match request.params.as_ref() {
            Some(params) => match serde_json::from_value(params.clone()) {
                Ok(req) => req,
                Err(e) => {
                    return JsonRpcResponse {
                        jsonrpc: "2.0".to_string(),
                        id: request.id,
                        result: None,
                        error: Some(JsonRpcError {
                            code: -32602,
                            message: format!("Invalid params: {e}"),
                            data: None,
                        }),
                    };
                }
            },
            None => {
                return JsonRpcResponse {
                    jsonrpc: "2.0".to_string(),
                    id: request.id,
                    result: None,
                    error: Some(JsonRpcError {
                        code: -32602,
                        message: "Missing params".to_string(),
                        data: None,
                    }),
                };
            }
        };

        let result = match tool_request.name.as_str() {
            "open_database" => self.open_database(&tool_request.arguments),
            "current_database" => self.current_database(),
            "list_tables" => self.list_tables(),
            "describe_table" => self.describe_table(&tool_request.arguments),
            "execute_query" => self.execute_query(&tool_request.arguments),
            "insert_data" => self.insert_data(&tool_request.arguments),
            "update_data" => self.update_data(&tool_request.arguments),
            "delete_data" => self.delete_data(&tool_request.arguments),
            "schema_change" => self.schema_change(&tool_request.arguments),
            _ => {
                return JsonRpcResponse {
                    jsonrpc: "2.0".to_string(),
                    id: request.id,
                    result: None,
                    error: Some(JsonRpcError {
                        code: -32601,
                        message: format!("Unknown tool: {}", tool_request.name),
                        data: None,
                    }),
                };
            }
        };

        // A failed tool call is a normal result with isError set, so the
        // client can show the error text to the model.
        let (text, is_error) = match result {
            Ok(text) => (text, false),
            Err(text) => (text, true),
        };
        JsonRpcResponse {
            jsonrpc: "2.0".to_string(),
            id: request.id,
            result: Some(json!({
                "content": [{
                    "type": "text",
                    "text": text
                }],
                "isError": is_error
            })),
            error: None,
        }
    }

    fn open_database(&self, arguments: &Option<Value>) -> Result<String, String> {
        let path = match arguments {
            Some(args) => match args.get("path") {
                Some(Value::String(p)) => p.clone(),
                _ => return Err("Missing or invalid path parameter".to_string()),
            },
            None => return Err("Missing path parameter".to_string()),
        };

        // Read the name as `.open` does: a `file:` URI, or a `path?key=value`
        // name, is a URI whose query gives the open options.
        let uri = database_uri(&path);
        // The query can hold the encryption key, so messages show the name
        // without it.
        let shown = database_name_without_query(&path);

        // Create parent directories if needed. A URI is not a file system path,
        // so its parent is not a directory to create.
        if path != ":memory:" && uri.is_none() {
            let db_path = PathBuf::from(&path);
            if let Some(parent) = db_path.parent() {
                if !parent.exists() {
                    if let Err(e) = std::fs::create_dir_all(parent) {
                        return Err(format!("Failed to create parent directories: {e}"));
                    }
                }
            }
        }

        // Open the new database connection
        let (io, conn) = if let Some(uri) = uri {
            match Connection::from_uri(&uri, self.db_opts, Arc::new(SqliteDialect)) {
                Ok(opened) => opened,
                Err(e) => return Err(format!("Failed to open database '{shown}': {e}")),
            }
        } else {
            match Database::open_new(
                &path,
                None::<&str>,
                OpenFlags::default(),
                self.db_opts,
                None,
                Arc::new(SqliteDialect),
            ) {
                Ok((io, db)) => match db.connect(ConnectOpts::new(SessionRole::Superuser)) {
                    Ok(c) => (io, c),
                    Err(e) => return Err(format!("Failed to connect to database '{shown}': {e}")),
                },
                Err(e) => return Err(format!("Failed to open database '{shown}': {e}")),
            }
        };

        // Update the connection and path
        *self.conn.lock().unwrap() = conn;
        *self.current_db_path.lock().unwrap() = reported_db_path(io.as_ref(), path.clone());

        Ok(format!("Successfully opened database: {shown}"))
    }

    fn current_database(&self) -> Result<String, String> {
        Ok(format!(
            "Current database: {}",
            self.current_db_path.lock().unwrap()
        ))
    }

    fn list_tables(&self) -> Result<String, String> {
        let query = "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY 1";

        let conn = self.conn.lock().unwrap().clone();
        match conn.query(query) {
            Ok(Some(mut rows)) => {
                let mut tables = Vec::new();

                let res = rows.run_with_row_callback(|row| {
                    if let Ok(DbValue::Text(table)) = row.get::<&DbValue>(0) {
                        tables.push(table.to_string());
                    }
                    Ok(())
                });
                if let Err(err) = res {
                    return Err(err.to_string());
                }

                if tables.is_empty() {
                    Ok("No tables found in the database".to_string())
                } else {
                    Ok(tables.join(", "))
                }
            }
            Ok(None) => Ok("No results returned from the query".to_string()),
            Err(e) => Err(format!("Error querying database: {e}")),
        }
    }

    fn describe_table(&self, arguments: &Option<Value>) -> Result<String, String> {
        let table_name = match arguments {
            Some(args) => match args.get("table_name") {
                Some(Value::String(name)) => name,
                _ => return Err("Missing or invalid table_name parameter".to_string()),
            },
            None => return Err("Missing table_name parameter".to_string()),
        };

        // Use table_xinfo to include generated columns (table_info hides them)
        let query = format!("PRAGMA table_xinfo({})", quote_ident(table_name));

        let conn = self.conn.lock().unwrap().clone();
        match conn.query(&query) {
            Ok(Some(mut rows)) => {
                let mut columns = Vec::new();
                let res = rows.run_with_row_callback(|row| {
                    if let (
                        Ok(col_name),
                        Ok(col_type),
                        Ok(not_null),
                        Ok(default_value),
                        Ok(pk),
                        Ok(hidden),
                    ) = (
                        row.get::<&DbValue>(1),
                        row.get::<&DbValue>(2),
                        row.get::<&DbValue>(3),
                        row.get::<&DbValue>(4),
                        row.get::<&DbValue>(5),
                        row.get::<&DbValue>(6),
                    ) {
                        let default_str = if matches!(default_value, DbValue::Null) {
                            "".to_string()
                        } else {
                            format!("DEFAULT {default_value}")
                        };

                        let generated_str = match hidden {
                            DbValue::Numeric(Numeric::Integer(2)) => " VIRTUAL GENERATED",
                            _ => "",
                        };

                        columns.push(
                            format!(
                                "{} {} {} {} {}{}",
                                col_name,
                                col_type,
                                if matches!(not_null, DbValue::Numeric(Numeric::Integer(1))) {
                                    "NOT NULL"
                                } else {
                                    "NULL"
                                },
                                default_str,
                                if matches!(pk, DbValue::Numeric(Numeric::Integer(position)) if *position > 0)
                                {
                                    "PRIMARY KEY"
                                } else {
                                    ""
                                },
                                generated_str
                            )
                            .trim()
                            .to_string(),
                        );
                    }
                    Ok(())
                });

                if let Err(err) = res {
                    return Err(err.to_string());
                }
                if columns.is_empty() {
                    Err(format!("Table '{table_name}' not found"))
                } else {
                    Ok(format!(
                        "Table '{table_name}' columns:\n{}",
                        columns.join("\n")
                    ))
                }
            }
            Ok(None) => Err(format!("Table '{table_name}' not found")),
            Err(e) => Err(format!("Error querying database: {e}")),
        }
    }

    fn execute_query(&self, arguments: &Option<Value>) -> Result<String, String> {
        let query = validated_query(arguments, StmtClass::Select)?;

        let conn = self.conn.lock().unwrap().clone();
        match conn.query(query) {
            Ok(Some(mut rows)) => {
                let mut results = Vec::new();

                // Get column names
                let headers: Vec<String> = (0..rows.num_columns())
                    .map(|i| rows.get_column_name(i).to_string())
                    .collect();

                // Get the data
                let res = rows.run_with_row_callback(|row| {
                    let mut row_data = Vec::new();

                    for value in row.get_values() {
                        row_data.push(value.to_string());
                    }

                    results.push(row_data);
                    Ok(())
                });

                if let Err(err) = res {
                    return Err(err.to_string());
                }

                // Format results as text table
                let mut output = String::new();
                if !headers.is_empty() {
                    output.push_str(&headers.join(" | "));
                    output.push('\n');
                    output.push_str(&"-".repeat(headers.join(" | ").len()));
                    output.push('\n');
                }

                for row in results {
                    output.push_str(&row.join(" | "));
                    output.push('\n');
                }

                if output.is_empty() {
                    Ok("No results returned from the query".to_string())
                } else {
                    Ok(output)
                }
            }
            Ok(None) => Ok("No results returned from the query".to_string()),
            Err(e) => Err(format!("Error executing query: {e}")),
        }
    }

    fn insert_data(&self, arguments: &Option<Value>) -> Result<String, String> {
        let query = validated_query(arguments, StmtClass::Insert)?;

        let conn = self.conn.lock().unwrap().clone();
        match conn.execute(query) {
            Ok(()) => Ok("INSERT successful.".to_string()),
            Err(e) => Err(format!("Error executing INSERT: {e}")),
        }
    }

    fn update_data(&self, arguments: &Option<Value>) -> Result<String, String> {
        let query = validated_query(arguments, StmtClass::Update)?;

        let conn = self.conn.lock().unwrap().clone();
        match conn.execute(query) {
            Ok(()) => Ok("UPDATE successful.".to_string()),
            Err(e) => Err(format!("Error executing UPDATE: {e}")),
        }
    }

    fn delete_data(&self, arguments: &Option<Value>) -> Result<String, String> {
        let query = validated_query(arguments, StmtClass::Delete)?;

        let conn = self.conn.lock().unwrap().clone();
        match conn.execute(query) {
            Ok(()) => Ok("DELETE successful.".to_string()),
            Err(e) => Err(format!("Error executing DELETE: {e}")),
        }
    }

    fn schema_change(&self, arguments: &Option<Value>) -> Result<String, String> {
        let query = validated_query(arguments, StmtClass::Schema)?;

        let conn = self.conn.lock().unwrap().clone();
        match conn.execute(query) {
            Ok(()) => Ok("Schema change successful.".to_string()),
            Err(e) => Err(format!("Error executing schema change: {e}")),
        }
    }
}

/// The path to show for a database: `:memory:` when its IO keeps the data in memory
/// (`--vfs memory`, `?mode=memory`, `?vfs=memory`), so a file name is never shown for
/// a database that does not use that file. Otherwise, the path without its URI
/// query, which can hold the encryption key.
fn reported_db_path(io: &dyn IO, path: String) -> String {
    if io.is_memory() {
        ":memory:".to_string()
    } else {
        database_name_without_query(&path).to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn memory_server() -> TursoMcpServer {
        memory_server_with_opts(DatabaseOpts::default())
    }

    /// A server on an in-memory database, whose `open_database` tool opens
    /// databases with `db_opts`.
    fn memory_server_with_opts(db_opts: DatabaseOpts) -> TursoMcpServer {
        let (io, conn) =
            Connection::from_uri(":memory:", DatabaseOpts::default(), Arc::new(SqliteDialect))
                .expect("open memory database");
        TursoMcpServer::new(
            conn,
            io.as_ref(),
            ":memory:".to_string(),
            Arc::new(AtomicUsize::new(0)),
            db_opts,
        )
    }

    fn query_arg(sql: &str) -> Option<Value> {
        Some(json!({ "query": sql }))
    }

    fn call_tool(server: &TursoMcpServer, name: &str, arguments: Value) -> JsonRpcResponse {
        server.handle_request(JsonRpcRequest {
            jsonrpc: "2.0".to_string(),
            id: Some(json!(1)),
            method: "tools/call".to_string(),
            params: Some(json!({ "name": name, "arguments": arguments })),
        })
    }

    fn seed_bench_orders(server: &TursoMcpServer) {
        let conn = server.conn.lock().unwrap().clone();
        conn.execute(
            "CREATE TABLE bench_orders (
                order_id INTEGER PRIMARY KEY,
                status TEXT NOT NULL,
                priority INTEGER NOT NULL
            )",
        )
        .unwrap();
        conn.execute("INSERT INTO bench_orders VALUES (1, 'READY', 1), (2, 'HOLD', 2)")
            .unwrap();
    }

    fn orders_dump(server: &TursoMcpServer) -> String {
        server
            .execute_query(&query_arg(
                "SELECT order_id, status, priority FROM bench_orders ORDER BY order_id",
            ))
            .unwrap()
    }

    #[test]
    fn ping_returns_empty_result() {
        let server = memory_server();
        let request: JsonRpcRequest =
            serde_json::from_str(r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#).unwrap();

        let response = serde_json::to_value(server.handle_request(request)).unwrap();

        assert_eq!(response, json!({ "jsonrpc": "2.0", "id": 1, "result": {} }));
    }

    fn reply_json(reply: Option<JsonRpcResponse>) -> Value {
        serde_json::to_value(reply.expect("a JSON-RPC reply must be written to stdout")).unwrap()
    }

    #[test]
    fn malformed_json_gets_parse_error() {
        let server = memory_server();

        let reply = reply_json(server.process_line("{bad json"));

        assert_eq!(
            reply,
            json!({
                "jsonrpc": "2.0",
                "id": null,
                "error": { "code": -32700, "message": "Parse error" }
            })
        );
    }

    #[test]
    fn request_without_method_gets_invalid_request_with_id() {
        let server = memory_server();

        let reply = reply_json(server.process_line(r#"{"jsonrpc":"2.0","id":5}"#));

        assert_eq!(
            reply,
            json!({
                "jsonrpc": "2.0",
                "id": 5,
                "error": { "code": -32600, "message": "Invalid Request" }
            })
        );
    }

    #[test]
    fn valid_request_still_dispatches() {
        let server = memory_server();

        let reply = reply_json(server.process_line(r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#));

        assert_eq!(reply, json!({ "jsonrpc": "2.0", "id": 1, "result": {} }));
    }

    #[test]
    fn notification_produces_no_reply() {
        let server = memory_server();

        assert!(server
            .process_line(r#"{"jsonrpc":"2.0","method":"ping"}"#)
            .is_none());
    }

    #[test]
    fn current_database_reports_path_opened_at_startup() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("startup.db").to_string_lossy().to_string();
        let (io, conn) =
            Connection::from_uri(&path, DatabaseOpts::default(), Arc::new(SqliteDialect)).unwrap();
        let server = TursoMcpServer::new(
            conn,
            io.as_ref(),
            path.clone(),
            Arc::new(AtomicUsize::new(0)),
            DatabaseOpts::default(),
        );

        assert_eq!(
            server.current_database(),
            Ok(format!("Current database: {path}"))
        );

        server
            .open_database(&Some(json!({ "path": ":memory:" })))
            .unwrap();
        assert_eq!(
            server.current_database(),
            Ok("Current database: :memory:".to_string())
        );
    }

    #[test]
    fn current_database_reports_memory_when_the_file_is_not_used() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("real.db").to_string_lossy().to_string();
        let memory = Ok("Current database: :memory:".to_string());

        let (io, db) = Database::open_new(
            &path,
            Some("memory"),
            OpenFlags::default(),
            DatabaseOpts::default(),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let server = TursoMcpServer::new(
            conn,
            io.as_ref(),
            path.clone(),
            Arc::new(AtomicUsize::new(0)),
            DatabaseOpts::default(),
        );
        assert_eq!(server.current_database(), memory, "--vfs memory");

        for uri in [
            format!("file:{path}?mode=memory"),
            format!("file:{path}?vfs=memory"),
        ] {
            let (io, conn) =
                Connection::from_uri(&uri, DatabaseOpts::default(), Arc::new(SqliteDialect))
                    .unwrap();
            let server = TursoMcpServer::new(
                conn,
                io.as_ref(),
                uri.clone(),
                Arc::new(AtomicUsize::new(0)),
                DatabaseOpts::default(),
            );
            assert_eq!(server.current_database(), memory, "startup {uri}");

            let server = memory_server();
            server.open_database(&Some(json!({ "path": uri }))).unwrap();
            assert_eq!(server.current_database(), memory, "open_database {uri}");
            let uri_parent = PathBuf::from(&uri).parent().unwrap().to_path_buf();
            assert!(
                !uri_parent.exists(),
                "open_database {uri} created {uri_parent:?}"
            );
        }
    }

    /// `open_database` reads a name with a query as a URI, as `.open` does.
    /// The query, which can hold the encryption key, is not a part of a file
    /// name, and the messages of the tools do not show it.
    #[test]
    fn open_database_applies_encryption_uri_parameters() {
        let hexkey = "b1bbfda4f589dc9daaf004fe21111e00dc00c98237102f5c7002a5669fc76327";
        let marker = "plaintext-marker";
        let dir = tempfile::TempDir::new().unwrap();
        let file_names = || -> Vec<String> {
            std::fs::read_dir(dir.path())
                .unwrap()
                .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
                .collect()
        };

        // Without encryption in the options, the open fails and creates no file.
        let path = dir.path().join("secret.db").to_string_lossy().to_string();
        let error = memory_server()
            .open_database(&Some(json!({
                "path": format!("{path}?cipher=aegis256&hexkey={hexkey}")
            })))
            .unwrap_err();
        assert_eq!(
            error,
            format!("Failed to open database '{path}': encryption is an opt in feature")
        );
        assert_eq!(file_names(), Vec::<String>::new());

        let encryption = DatabaseOpts::new().with_encryption(true);
        let server = memory_server_with_opts(encryption);
        for (prefix, file_name) in [("", "secret.db"), ("file:", "uri.db")] {
            let path = dir.path().join(file_name).to_string_lossy().to_string();
            let name = format!("{prefix}{path}?cipher=aegis256&hexkey={hexkey}");
            assert_eq!(
                server.open_database(&Some(json!({ "path": name }))),
                Ok(format!("Successfully opened database: {prefix}{path}"))
            );
            assert_eq!(
                server.current_database(),
                Ok(format!("Current database: {prefix}{path}"))
            );
            let conn = server.conn.lock().unwrap().clone();
            conn.execute("CREATE TABLE t(v TEXT)").unwrap();
            conn.execute(format!("INSERT INTO t VALUES ('{marker}')"))
                .unwrap();
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
            server
                .open_database(&Some(json!({ "path": ":memory:" })))
                .unwrap();

            let names = file_names();
            assert!(
                names.iter().all(|name| !name.contains("hexkey")),
                "a file name holds the key: {names:?}"
            );
            for name in &names {
                let contents = std::fs::read(dir.path().join(name)).unwrap();
                assert!(
                    !contents
                        .windows(marker.len())
                        .any(|window| window == marker.as_bytes()),
                    "{name} holds the row in plaintext"
                );
            }
            let db = std::fs::read(&path).unwrap();
            assert!(
                db.len() >= 16 && &db[..16] != b"SQLite format 3\0",
                "{file_name} does not start with an encrypted header"
            );

            let (_io, conn) = Connection::from_uri(
                &format!("file:{path}?cipher=aegis256&hexkey={hexkey}"),
                encryption,
                Arc::new(SqliteDialect),
            )
            .unwrap();
            let mut rows = conn.query("SELECT v FROM t").unwrap().unwrap();
            let mut values = Vec::new();
            rows.run_with_row_callback(|row| {
                values.push(row.get::<&str>(0)?.to_string());
                Ok(())
            })
            .unwrap();
            assert_eq!(values, vec![marker.to_string()], "{file_name}");
        }
    }

    #[test]
    fn execute_query_cannot_load_extensions() {
        let (io, conn) = Connection::from_uri(
            ":memory:",
            DatabaseOpts::new().turso_cli(),
            Arc::new(SqliteDialect),
        )
        .expect("open memory database");
        let server = TursoMcpServer::new(
            conn,
            io.as_ref(),
            ":memory:".to_string(),
            Arc::new(AtomicUsize::new(0)),
            DatabaseOpts::default(),
        );

        let result = server
            .execute_query(&query_arg("SELECT load_extension('nonexistent')"))
            .unwrap_err();

        assert!(
            result.contains("runtime extension loading is disabled"),
            "expected extension loading to be disabled, got: {result}"
        );
    }

    #[test]
    fn update_data_rejects_trailing_delete() {
        let server = memory_server();
        seed_bench_orders(&server);

        let result = server.update_data(&query_arg(
            "UPDATE bench_orders SET status='DONE' WHERE order_id=1; DELETE FROM bench_orders WHERE order_id=2",
        )).unwrap_err();

        assert!(
            result.contains("Only a single UPDATE statement is allowed"),
            "expected single-statement rejection, got: {result}"
        );

        let dump = orders_dump(&server);
        assert!(
            dump.contains("1 | READY | 1"),
            "UPDATE must not run: {dump}"
        );
        assert!(
            dump.contains("2 | HOLD | 2"),
            "trailing DELETE must not run: {dump}"
        );
    }

    #[test]
    fn update_data_allows_semicolon_inside_string() {
        let server = memory_server();
        seed_bench_orders(&server);

        let result = server.update_data(&query_arg(
            "UPDATE bench_orders SET status='DONE; DELETE' WHERE order_id=1",
        ));
        assert_eq!(result, Ok("UPDATE successful.".to_string()));

        let dump = orders_dump(&server);
        assert!(dump.contains("1 | DONE; DELETE | 1"), "{dump}");
        assert!(dump.contains("2 | HOLD | 2"), "{dump}");
    }

    #[test]
    fn insert_data_rejects_trailing_delete() {
        let server = memory_server();
        seed_bench_orders(&server);

        let result = server.insert_data(&query_arg(
            "INSERT INTO bench_orders VALUES (3, 'NEW', 3); DELETE FROM bench_orders WHERE order_id=2",
        )).unwrap_err();

        assert!(
            result.contains("Only a single INSERT statement is allowed"),
            "expected single-statement rejection, got: {result}"
        );
        assert!(!orders_dump(&server).contains("3 | NEW | 3"));
        assert!(orders_dump(&server).contains("2 | HOLD | 2"));
    }

    #[test]
    fn delete_data_rejects_trailing_drop() {
        let server = memory_server();
        seed_bench_orders(&server);

        let result = server
            .delete_data(&query_arg(
                "DELETE FROM bench_orders WHERE order_id=1; DROP TABLE bench_orders",
            ))
            .unwrap_err();

        assert!(
            result.contains("Only a single DELETE statement is allowed"),
            "expected single-statement rejection, got: {result}"
        );
        let dump = orders_dump(&server);
        assert!(dump.contains("1 | READY | 1"), "{dump}");
        assert!(dump.contains("2 | HOLD | 2"), "{dump}");
    }

    #[test]
    fn schema_change_rejects_trailing_delete() {
        let server = memory_server();
        seed_bench_orders(&server);

        let result = server
            .schema_change(&query_arg(
                "CREATE TABLE extra (id INTEGER); DELETE FROM bench_orders",
            ))
            .unwrap_err();

        assert!(
            result.contains("Only a single schema modification statement is allowed"),
            "expected single-statement rejection, got: {result}"
        );
        assert!(orders_dump(&server).contains("1 | READY | 1"));
        assert!(orders_dump(&server).contains("2 | HOLD | 2"));
    }

    #[test]
    fn execute_query_rejects_trailing_delete() {
        let server = memory_server();
        seed_bench_orders(&server);

        let result = server.execute_query(&query_arg(
            "SELECT order_id FROM bench_orders WHERE order_id=1; DELETE FROM bench_orders WHERE order_id=2",
        )).unwrap_err();

        assert!(
            result.contains("Only a single SELECT query is allowed"),
            "expected single-statement rejection, got: {result}"
        );
        assert!(orders_dump(&server).contains("2 | HOLD | 2"));
    }

    #[test]
    fn update_data_accepts_single_update() {
        let server = memory_server();
        seed_bench_orders(&server);

        let result = server.update_data(&query_arg(
            "UPDATE bench_orders SET status='DONE' WHERE order_id=1",
        ));
        assert_eq!(result, Ok("UPDATE successful.".to_string()));
        assert!(orders_dump(&server).contains("1 | DONE | 1"));
        assert!(orders_dump(&server).contains("2 | HOLD | 2"));
    }

    #[test]
    fn call_tool_sets_is_error_on_failure() {
        let server = memory_server();

        let rejected = call_tool(
            &server,
            "execute_query",
            json!({ "query": "UPDATE missing SET value = 1" }),
        );
        let result = rejected.result.expect("tool failure must be a result");
        assert!(rejected.error.is_none());
        assert_eq!(result["isError"], json!(true), "{result}");
        assert_eq!(
            result["content"][0]["text"],
            json!("Only SELECT queries are allowed")
        );

        let failed = call_tool(
            &server,
            "execute_query",
            json!({ "query": "SELECT * FROM missing" }),
        );
        let result = failed.result.expect("tool failure must be a result");
        assert_eq!(result["isError"], json!(true), "{result}");

        let missing_query = call_tool(&server, "insert_data", json!({}));
        let result = missing_query.result.expect("tool failure must be a result");
        assert_eq!(result["isError"], json!(true), "{result}");
    }

    #[test]
    fn call_tool_clears_is_error_on_success() {
        let server = memory_server();

        let response = call_tool(&server, "execute_query", json!({ "query": "SELECT 1" }));
        let result = response.result.expect("tool success must be a result");
        assert_eq!(result["isError"], json!(false), "{result}");
        assert_eq!(result["content"][0]["text"], json!("1\n-\n1\n"));
    }

    #[test]
    fn call_tool_unknown_tool_is_protocol_error() {
        let server = memory_server();

        let response = call_tool(&server, "no_such_tool", json!({}));
        assert!(response.result.is_none());
        assert_eq!(response.error.expect("JSON-RPC error").code, -32601);
    }

    #[test]
    fn describe_table_accepts_names_that_need_quoting() {
        let server = memory_server();
        let conn = server.conn.lock().unwrap().clone();
        conn.execute(r#"CREATE TABLE "order items" (id INTEGER, label TEXT)"#)
            .unwrap();
        conn.execute(r#"CREATE TABLE "a""b" (x INTEGER)"#).unwrap();
        conn.execute("CREATE TABLE plain (y TEXT)").unwrap();

        assert_eq!(
            server.describe_table(&Some(json!({ "table_name": "order items" }))),
            Ok("Table 'order items' columns:\nid INTEGER NULL\nlabel TEXT NULL".to_string())
        );
        assert_eq!(
            server.describe_table(&Some(json!({ "table_name": "a\"b" }))),
            Ok("Table 'a\"b' columns:\nx INTEGER NULL".to_string())
        );
        assert_eq!(
            server.describe_table(&Some(json!({ "table_name": "plain" }))),
            Ok("Table 'plain' columns:\ny TEXT NULL".to_string())
        );
    }

    #[test]
    fn describe_table_marks_every_column_of_a_composite_primary_key() {
        let server = memory_server();
        let conn = server.conn.lock().unwrap().clone();
        conn.execute("CREATE TABLE t (a INTEGER, b INTEGER, c TEXT, PRIMARY KEY (a, b))")
            .unwrap();

        assert_eq!(
            server.describe_table(&Some(json!({ "table_name": "t" }))),
            Ok(
                "Table 't' columns:\na INTEGER NULL  PRIMARY KEY\nb INTEGER NULL  PRIMARY KEY\nc TEXT NULL"
                    .to_string()
            )
        );
    }
}
