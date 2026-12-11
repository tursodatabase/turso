// synctest driver for the JavaScript sync SDK (@tursodatabase/sync, native).
// The protocol is in ../PROTOCOL.md. One process drives one client.
//
// The SDK gives one connection for each database. All named connections use
// this one connection, so they share transactions.
import { createInterface } from "node:readline";
import { connect } from "../../../../bindings/javascript/sync/packages/native/dist/promise.js";

let opts = null;
let db = null;
const tasks = new Map();
const warnedConns = new Set();

function send(obj) {
    process.stdout.write(JSON.stringify(obj) + "\n");
}

function log(msg) {
    process.stderr.write(`[js-driver] ${msg}\n`);
}

function encodeValue(v) {
    if (v === null || v === undefined) return null;
    if (typeof v === "bigint") return { i: v.toString() };
    if (typeof v === "number") {
        // safeIntegers is on, so a number is always a real value.
        return { f: v };
    }
    if (typeof v === "string") return { t: v };
    if (typeof v === "boolean") return v;
    if (v instanceof Uint8Array || v instanceof ArrayBuffer) {
        return { b: Buffer.from(v).toString("base64") };
    }
    throw new Error(`unsupported value type: ${typeof v}`);
}

async function openDb() {
    db = await connect(opts);
    db.defaultSafeIntegers(true);
}

function requireDb() {
    if (db == null) throw new Error("database is not open");
    return db;
}

function useConn(name) {
    const conn = name ?? "main";
    if (conn !== "main" && !warnedConns.has(conn)) {
        warnedConns.add(conn);
        log(`connection '${conn}' shares the single connection of the JS SDK`);
    }
    return requireDb();
}

async function execStmts(conn, stmts) {
    const d = useConn(conn);
    const rows = [];
    for (const sql of stmts) {
        const stmt = await d.prepare(sql);
        try {
            stmt.raw(true);
            stmt.safeIntegers(true);
            for (const row of await stmt.all()) {
                rows.push(row.map(encodeValue));
            }
        } finally {
            stmt.close();
        }
    }
    return rows;
}

async function runOp(req) {
    switch (req.cmd) {
        case "open":
            opts = { path: req.path, url: req.url, clientName: req.client_name };
            await openDb();
            return [];
        case "exec":
            return await execStmts(req.conn, req.stmts ?? []);
        case "pull":
            return [[await requireDb().pull()]];
        case "push":
            await requireDb().push();
            return [];
        case "sync":
            await requireDb().push();
            return [[await requireDb().pull()]];
        case "checkpoint":
            await requireDb().checkpoint();
            return [];
        case "reopen":
            await requireDb().close();
            db = null;
            await openDb();
            return [];
        case "close": {
            const d = useConn(req.conn);
            if (d.inTransaction) await d.exec("ROLLBACK");
            return [];
        }
        default:
            throw new Error(`unknown command: ${req.cmd}`);
    }
}

async function respond(req) {
    try {
        return { id: req.id, ok: true, rows: await runOp(req) };
    } catch (err) {
        return { id: req.id, ok: false, error: err?.message ?? String(err) };
    }
}

async function handle(req) {
    if (req.cmd === "spawn") {
        if (tasks.has(req.task)) {
            send({ id: req.id, ok: false, error: `task ${req.task} already exists` });
            return;
        }
        tasks.set(req.task, respond(req.op));
        send({ id: req.id, ok: true });
        return;
    }
    if (req.cmd === "wait") {
        const task = tasks.get(req.task);
        if (task == null) {
            send({ id: req.id, ok: false, error: `unknown task ${req.task}` });
            return;
        }
        tasks.delete(req.task);
        const res = await task;
        send({ ...res, id: req.id });
        return;
    }
    send(await respond(req));
}

// Requests other than spawn run one after another, in the order they come.
// A spawned op runs in the background; its promise is not awaited here.
let queue = Promise.resolve();
const rl = createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on("line", (line) => {
    if (line.trim() === "") return;
    let req;
    try {
        req = JSON.parse(line);
    } catch (err) {
        log(`bad request line: ${line}`);
        return;
    }
    queue = queue.then(() => handle(req)).catch((err) => log(`internal error: ${err?.stack ?? err}`));
});
rl.on("close", async () => {
    await queue;
    await Promise.allSettled(tasks.values());
    if (db != null) {
        try { await db.close(); } catch (err) { log(`close: ${err?.message ?? err}`); }
    }
    process.exit(0);
});
