import { randomUUID } from "node:crypto";
import { unlinkSync, writeFileSync } from "node:fs";
import { expect, test } from 'vitest'
import { Database, SqliteError } from './compat.js'
import { Database as NativeDatabase } from '#index'

test('classifySql treats reindex as write', () => {
    const db = new NativeDatabase(':memory:');
    db.connectSync();
    try {
        expect(db.classifySql('SELECT 1')).toEqual('read');
        expect(db.classifySql('BEGIN')).toEqual('begin');
        expect(db.classifySql('COMMIT')).toEqual('commit');
        expect(db.classifySql('ROLLBACK')).toEqual('rollback');

        expect(db.classifySql('REINDEX')).toEqual('write');
        expect(db.classifySql('REINDEX idx')).toEqual('write');
        expect(db.classifySql('REINDEX main.idx')).toEqual('write');
    } finally {
        db.close();
    }
})

test('errors carry the SQLite message and result code name', () => {
    const db = new Database(':memory:');
    db.exec('PRAGMA foreign_keys = ON');
    db.exec('CREATE TABLE t(a UNIQUE, b NOT NULL DEFAULT 1, c CHECK(c < 5))');
    db.exec('CREATE TABLE p(id INTEGER PRIMARY KEY)');
    db.exec('CREATE TABLE ch(pid REFERENCES p(id))');
    db.exec('INSERT INTO t(a) VALUES (1)');
    db.exec('INSERT INTO p VALUES (1)');
    db.exec('CREATE TABLE k(id TEXT PRIMARY KEY)');
    db.exec('CREATE TABLE pair(a, b, PRIMARY KEY(a, b))');
    db.exec("INSERT INTO k VALUES ('x')");
    db.exec('INSERT INTO pair VALUES (1, 1), (1, 2)');
    db.exec('CREATE TABLE s(a INTEGER) STRICT');
    db.exec('CREATE TABLE tr(a)');
    db.exec("CREATE TRIGGER trg BEFORE INSERT ON tr BEGIN SELECT RAISE(ABORT, 'nope'); END");
    const notADatabase = `test-${randomUUID()}.db`;
    writeFileSync(notADatabase, Buffer.alloc(8192, 7));
    const cases: [() => unknown, string, string][] = [
        [() => db.prepare('INSERT INTO t(a) VALUES (1)').run(), 'SQLITE_CONSTRAINT_UNIQUE', 'UNIQUE constraint failed: t.a'],
        [() => db.exec('INSERT INTO t(a) VALUES (1)'), 'SQLITE_CONSTRAINT_UNIQUE', 'UNIQUE constraint failed: t.a'],
        [() => db.prepare('INSERT INTO t(a, b) VALUES (2, NULL)').get(), 'SQLITE_CONSTRAINT_NOTNULL', 'NOT NULL constraint failed: t.b'],
        [() => db.prepare('INSERT INTO t(a, c) VALUES (3, 9) RETURNING a').all(), 'SQLITE_CONSTRAINT_CHECK', 'CHECK constraint failed: c < 5'],
        [() => db.prepare('INSERT INTO p VALUES (1)').run(), 'SQLITE_CONSTRAINT_PRIMARYKEY', 'UNIQUE constraint failed: p.id'],
        [() => db.prepare("INSERT INTO k VALUES ('x')").run(), 'SQLITE_CONSTRAINT_PRIMARYKEY', 'UNIQUE constraint failed: k.id'],
        [() => db.prepare('INSERT INTO pair VALUES (1, 1)').run(), 'SQLITE_CONSTRAINT_PRIMARYKEY', 'UNIQUE constraint failed: pair.a, pair.b'],
        [() => db.prepare('UPDATE pair SET b = 1 WHERE b = 2').run(), 'SQLITE_CONSTRAINT_PRIMARYKEY', 'UNIQUE constraint failed: pair.a, pair.b'],
        [() => db.prepare('INSERT INTO ch VALUES (9)').run(), 'SQLITE_CONSTRAINT_FOREIGNKEY', 'FOREIGN KEY constraint failed'],
        [() => db.prepare("INSERT INTO s VALUES ('x')").run(), 'SQLITE_CONSTRAINT_DATATYPE', 'cannot store TEXT value in INTEGER column s.a'],
        [() => db.prepare('INSERT INTO tr VALUES (1)').run(), 'SQLITE_CONSTRAINT_TRIGGER', 'nope'],
        [() => db.prepare('SYNTAX ERROR'), 'SQLITE_ERROR', 'near "SYNTAX": syntax error'],
        [() => db.prepare('SELECT * FROM missing'), 'SQLITE_ERROR', 'no such table: missing'],
        [() => db.prepare("SELECT json_extract('{', '$')").get(), 'SQLITE_ERROR', 'malformed JSON'],
        [() => new Database(notADatabase), 'SQLITE_NOTADB', 'file is not a database'],
    ];
    for (const [run, code, message] of cases) {
        let error: any;
        try { run(); } catch (e) { error = e; }
        expect(error).toBeInstanceOf(SqliteError);
        expect({ code: error.code, message: error.message }).toEqual({ code, message });
    }
    unlinkSync(notADatabase);
})

test('insert returning test', () => {
    const db = new Database(':memory:');
    db.prepare(`create table t (x);`).run();
    const x1 = db.prepare(`insert into t values (1), (2) returning x`).get();
    const x2 = db.prepare(`insert into t values (3), (4) returning x`).get();
    expect(x1).toEqual({ x: 1 });
    expect(x2).toEqual({ x: 3 });
    const all = db.prepare(`select * from t`).all();
    expect(all).toEqual([{ x: 1 }, { x: 2 }, { x: 3 }, { x: 4 }])
})

test('in-memory db', () => {
    const db = new Database(":memory:");
    db.exec("CREATE TABLE t(x)");
    db.exec("INSERT INTO t VALUES (1), (2), (3)");
    const stmt = db.prepare("SELECT * FROM t WHERE x % 2 = ?");
    const rows = stmt.all([1]);
    expect(rows).toEqual([{ x: 1 }, { x: 3 }]);
})

test('exec multiple statements', async () => {
    const db = new Database(":memory:");
    db.exec("CREATE TABLE t(x); INSERT INTO t VALUES (1); INSERT INTO t VALUES (2)");
    const stmt = db.prepare("SELECT * FROM t");
    const rows = stmt.all();
    expect(rows).toEqual([{ x: 1 }, { x: 2 }]);
})

test('expanded rows collapse duplicate column names like better-sqlite3', () => {
    const db = new Database(":memory:");
    db.exec("CREATE TABLE role(path TEXT); CREATE TABLE org_unit(path TEXT)");
    db.exec("INSERT INTO role VALUES ('/Employee'); INSERT INTO org_unit VALUES ('/')");

    const stmt = db.prepare("SELECT role.path, org_unit.path FROM role JOIN org_unit");
    const row = stmt.get();

    expect(Object.keys(row)).toEqual(["path"]);
    expect(row.path).toBe("/");
    expect(row[0]).toBe(undefined);
    expect(row[1]).toBe(undefined);
    expect(row).toEqual({ path: "/" });

    expect(stmt.raw(true).get()).toEqual(["/Employee", "/"]);
})

test('a held statement names its columns after a schema change, as in better-sqlite3', () => {
    const db = new Database(":memory:");
    db.exec("CREATE TABLE t(a, other, b); INSERT INTO t VALUES ('a0', 'd', 'b0')");
    const stmt = db.prepare("SELECT * FROM t");
    expect(stmt.all()).toEqual([{ a: "a0", other: "d", b: "b0" }]);

    db.exec("ALTER TABLE t DROP COLUMN other");
    expect(stmt.all()).toEqual([{ a: "a0", b: "b0" }]);

    db.exec("ALTER TABLE t ADD COLUMN c DEFAULT 'c0'");
    db.exec("ALTER TABLE t ADD COLUMN d DEFAULT 'd0'");
    expect(stmt.get()).toEqual({ a: "a0", b: "b0", c: "c0", d: "d0" });

    db.exec("ALTER TABLE t RENAME COLUMN a TO z");
    expect(stmt.get()).toEqual({ z: "a0", b: "b0", c: "c0", d: "d0" });
})

test('batch reports the current columns when the schema changes after the prepare', () => {
    const db = new Database(":memory:");
    db.exec("CREATE TABLE t(a TEXT, other TEXT, b INTEGER); INSERT INTO t VALUES ('a0', 'd', 1)");

    // Another process can change the schema between the prepare and the first step.
    const native = (db as any).db;
    const prepare = native.prepare.bind(native);
    let alter = "";
    native.prepare = (sql: string) => {
        const stmt = prepare(sql);
        const alterStmt = prepare(alter);
        const STEP_DONE = 2;
        while (alterStmt.stepSync()[0] !== STEP_DONE) native.ioLoopSync();
        alterStmt.finalize();
        return stmt;
    };

    alter = "ALTER TABLE t DROP COLUMN other";
    let [result] = db.batch(["SELECT * FROM t"], { raw: true });
    expect(result.columns).toEqual(["a", "b"]);
    expect(result.columnTypes).toEqual(["TEXT", "INTEGER"]);
    expect(result.rows).toEqual([["a0", 1]]);

    alter = "ALTER TABLE t ADD COLUMN c TEXT DEFAULT 'c0'";
    [result] = db.batch(["SELECT * FROM t"]);
    expect(result.columns).toEqual(["a", "b", "c"]);
    expect(result.rows).toEqual([{ a: "a0", b: 1, c: "c0" }]);

    alter = "ALTER TABLE t RENAME COLUMN a TO z";
    [result] = db.batch(["SELECT * FROM t WHERE false"]);
    expect(result.columns).toEqual(["z", "b", "c"]);
})

test('readonly-db', () => {
    const path = `test-${randomUUID()}.db`;
    try {
        {
            const rw = new Database(path);
            rw.exec("CREATE TABLE t(x)");
            rw.exec("INSERT INTO t VALUES (1)");
            rw.close();
        }
        {
            const ro = new Database(path, { readonly: true });
            expect(() => ro.exec("INSERT INTO t VALUES (2)")).toThrowError(/attempt to write a readonly database/g);
            expect(ro.prepare("SELECT * FROM t").all()).toEqual([{ x: 1 }])
            ro.close();
        }
    } finally {
        unlinkSync(path);
        unlinkSync(`${path}-wal`);
    }
})

test('file-must-exist', () => {
    const path = `test-${randomUUID()}.db`;
    let error: any;
    try { new Database(path, { fileMustExist: true }); } catch (e) { error = e; }
    expect(error).toBeInstanceOf(SqliteError);
    expect(error.code).toBe('SQLITE_CANTOPEN');
    expect(error.message).toContain('I/O error (open)');
})

test('on-disk db', () => {
    const path = `test-${randomUUID()}.db`;
    try {
        const db1 = new Database(path);
        db1.exec("CREATE TABLE t(x)");
        db1.exec("INSERT INTO t VALUES (1), (2), (3)");
        const stmt1 = db1.prepare("SELECT * FROM t WHERE x % 2 = ?");
        expect(stmt1.columns()).toEqual([{ name: "x", column: "x", database: "main", table: "t", type: null }]);
        const rows1 = stmt1.all([1]);
        expect(rows1).toEqual([{ x: 1 }, { x: 3 }]);
        db1.close();

        const db2 = new Database(path);
        const stmt2 = db2.prepare("SELECT * FROM t WHERE x % 2 = ?");
        expect(stmt2.columns()).toEqual([{ name: "x", column: "x", database: "main", table: "t", type: null }]);
        const rows2 = stmt2.all([1]);
        expect(rows2).toEqual([{ x: 1 }, { x: 3 }]);
        db2.close();
    } finally {
        unlinkSync(path);
        unlinkSync(`${path}-wal`);
    }
})

test('attach', () => {
    const path1 = `test-${randomUUID()}.db`;
    const path2 = `test-${randomUUID()}.db`;
    try {
        const db1 = new Database(path1, { experimental: ["attach"] });
        db1.exec("CREATE TABLE t(x)");
        db1.exec("INSERT INTO t VALUES (1), (2), (3)");
        const db2 = new Database(path2, { experimental: ["attach"] });
        db2.exec("CREATE TABLE q(x)");
        db2.exec("INSERT INTO q VALUES (4), (5), (6)");

        db1.exec(`ATTACH '${path2}' as secondary`);

        const stmt = db1.prepare("SELECT * FROM t UNION ALL SELECT * FROM secondary.q");
        expect(stmt.columns()).toEqual([{ name: "x", column: "x", database: "main", table: "t", type: null }]);
        const rows = stmt.all([1]);
        expect(rows).toEqual([{ x: 1 }, { x: 2 }, { x: 3 }, { x: 4 }, { x: 5 }, { x: 6 }]);
    } finally {
        unlinkSync(path1);
        unlinkSync(`${path1}-wal`);
        unlinkSync(path2);
        unlinkSync(`${path2}-wal`);
    }
})

test('blobs', () => {
    const db = new Database(":memory:");
    const rows = db.prepare("SELECT x'1020' as x").all();
    expect(rows).toEqual([{ x: Buffer.from([16, 32]) }])
})

test('encryption', () => {
    const path = `test-encryption-${randomUUID()}.db`;
    const hexkey = 'b1bbfda4f589dc9daaf004fe21111e00dc00c98237102f5c7002a5669fc76327';
    const wrongKey = 'aaaaaaa4f589dc9daaf004fe21111e00dc00c98237102f5c7002a5669fc76327';
    try {
        const db = new Database(path, {
            encryption: { cipher: 'aegis256', hexkey }
        });
        db.exec("CREATE TABLE t(x)");
        db.exec("INSERT INTO t SELECT 'secret' FROM generate_series(1, 1024)");
        db.exec("PRAGMA wal_checkpoint(truncate)");
        db.close();

        // lets re-open with the same key
        const db2 = new Database(path, {
            encryption: { cipher: 'aegis256', hexkey }
        });
        const rows = db2.prepare("SELECT COUNT(*) as cnt FROM t").all();
        expect(rows).toEqual([{ cnt: 1024 }]);
        db2.close();

        // opening with wrong key MUST fail
        expect(() => {
            const db3 = new Database(path, {
                encryption: { cipher: 'aegis256', hexkey: wrongKey }
            });
            db3.prepare("SELECT * FROM t").all();
        }).toThrow();

        // opening without encryption MUST fail
        expect(() => {
            const db5 = new Database(path);
            db5.prepare("SELECT * FROM t").all();
        }).toThrow();
    } finally {
        unlinkSync(path);
    }
})

test('a transaction function called inside another runs as a savepoint, as in better-sqlite3', () => {
    const db = new Database(':memory:');
    db.exec('CREATE TABLE t (x INTEGER)');
    const insert = db.prepare('INSERT INTO t VALUES (?)');
    const inner = db.transaction((x) => {
        insert.run(x);
        if (x === 2) throw new Error('inner failed');
    });
    const outer = db.transaction(() => {
        inner(1);
        expect(() => inner(2)).toThrow('inner failed');
        insert.run(3);
    });
    outer();
    expect(db.prepare('SELECT x FROM t ORDER BY x').all()).toEqual([{ x: 1 }, { x: 3 }]);
})

test('transaction functions nest three deep, each level rolling back only itself', () => {
    const db = new Database(':memory:');
    db.exec('CREATE TABLE t (x INTEGER)');
    const insert = db.prepare('INSERT INTO t VALUES (?)');
    const inner = db.transaction((x) => {
        insert.run(x);
        throw new Error('inner failed');
    });
    const middle = db.transaction(() => {
        insert.run(2);
        expect(() => inner(3)).toThrow('inner failed');
        insert.run(4);
    });
    const outer = db.transaction(() => {
        insert.run(1);
        middle();
        insert.run(5);
    });
    outer();
    expect(db.inTransaction).toBe(false);
    expect(db.prepare('SELECT x FROM t ORDER BY x').all()).toEqual([{ x: 1 }, { x: 2 }, { x: 4 }, { x: 5 }]);
})

test('an error that leaves every nested transaction function rolls back the whole transaction', () => {
    const db = new Database(':memory:');
    db.exec('CREATE TABLE t (x INTEGER)');
    const insert = db.prepare('INSERT INTO t VALUES (?)');
    const inner = db.transaction((x) => {
        insert.run(x);
        throw new Error('inner failed');
    });
    const outer = db.transaction(() => {
        insert.run(1);
        inner(2);
    });
    expect(() => outer()).toThrow('inner failed');
    expect(db.inTransaction).toBe(false);
    expect(db.prepare('SELECT x FROM t').all()).toEqual([]);
    db.transaction(() => insert.run(3))();
    expect(db.prepare('SELECT x FROM t').all()).toEqual([{ x: 3 }]);
})
