import array
import logging
import os
import sqlite3
import sys
import threading
import time

import pytest
import turso

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s", force=True)


def connect(provider, database, **kwargs):
    if provider == "turso":
        return turso.connect(database, **kwargs)
    if provider == "sqlite3":
        return sqlite3.connect(database, **kwargs)
    raise Exception(f"Provider `{provider}` is not supported")


@pytest.fixture(autouse=True)
def setup_database():
    db_path = "tests/database.db"
    db_wal_path = "tests/database.db-wal"

    # Ensure the database file is created fresh for each test
    try:
        if os.path.exists(db_path):
            os.remove(db_path)
        if os.path.exists(db_wal_path):
            os.remove(db_wal_path)
    except PermissionError as e:
        print(f"Failed to clean up: {e}")

    # Create a new database file
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE IF NOT EXISTS users (id INT PRIMARY KEY, username TEXT)")
    cursor.execute("""
        INSERT INTO users (id, username)
        SELECT 1, 'alice'
        WHERE NOT EXISTS (SELECT 1 FROM users WHERE id = 1)
    """)
    cursor.execute("""
        INSERT INTO users (id, username)
        SELECT 2, 'bob'
        WHERE NOT EXISTS (SELECT 1 FROM users WHERE id = 2)
    """)
    conn.commit()
    conn.close()

    yield db_path

    # Cleanup after the test
    try:
        if os.path.exists(db_path):
            os.remove(db_path)
        if os.path.exists(db_wal_path):
            os.remove(db_wal_path)
    except PermissionError as e:
        print(f"Failed to clean up: {e}")


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_fetchall_select_all_users(provider, setup_database):
    conn = connect(provider, setup_database)
    cursor = conn.cursor()
    cursor.execute("SELECT * FROM users")

    users = cursor.fetchall()

    conn.close()
    assert users
    assert users == [(1, "alice"), (2, "bob")]


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_fetchall_select_user_ids(provider):
    conn = connect(provider, "tests/database.db")
    cursor = conn.cursor()
    cursor.execute("SELECT id FROM users")

    user_ids = cursor.fetchall()

    conn.close()
    assert user_ids
    assert user_ids == [(1,), (2,)]


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_in_memory_fetchone_select_all_users(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, username TEXT)")
    cursor.execute("INSERT INTO users VALUES (1, 'alice')")

    cursor.execute("SELECT * FROM users")

    alice = cursor.fetchone()

    conn.close()
    assert alice
    assert alice == (1, "alice")


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_in_memory_index(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE users (name TEXT PRIMARY KEY, email TEXT)")
    cursor.execute("CREATE INDEX email_idx ON users(email)")
    cursor.execute("INSERT INTO users VALUES ('alice', 'a@b.c'), ('bob', 'b@d.e')")

    cursor.execute("SELECT * FROM users WHERE email = 'a@b.c'")
    alice = cursor.fetchall()

    cursor.execute("SELECT * FROM users WHERE email = 'b@d.e'")
    bob = cursor.fetchall()

    conn.close()
    assert alice == [("alice", "a@b.c")]
    assert bob == [("bob", "b@d.e")]


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_fetchone_select_all_users(provider):
    conn = connect(provider, "tests/database.db")
    cursor = conn.cursor()
    cursor.execute("SELECT * FROM users")

    alice = cursor.fetchone()
    assert alice
    assert alice == (1, "alice")

    bob = cursor.fetchone()

    conn.close()
    assert bob
    assert bob == (2, "bob")


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_fetchone_select_max_user_id(provider):
    conn = connect(provider, "tests/database.db")
    cursor = conn.cursor()
    cursor.execute("SELECT MAX(id) FROM users")

    max_id = cursor.fetchone()

    conn.close()
    assert max_id
    assert max_id == (2,)


# Test case for: https://github.com/tursodatabase/turso/issues/494
@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_commit(provider):
    conn = connect(provider, "tests/database.db")
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS users_b (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            username TEXT NOT NULL,
            email TEXT NOT NULL,
            role TEXT NOT NULL,
            created_at DATETIME NOT NULL DEFAULT (datetime('now'))
        )
    """)

    conn.commit()

    sample_users = [
        ("alice", "alice@example.com", "admin"),
        ("bob", "bob@example.com", "user"),
        ("charlie", "charlie@example.com", "moderator"),
        ("diana", "diana@example.com", "user"),
    ]

    for username, email, role in sample_users:
        cur.execute("INSERT INTO users_b (username, email, role) VALUES (?, ?, ?)", (username, email, role))

    conn.commit()

    # Now query the table
    res = cur.execute("SELECT * FROM users_b")
    record = res.fetchone()

    conn.close()
    assert record


# Test case for: https://github.com/tursodatabase/turso/issues/2002
@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_first_rollback(provider, tmp_path):
    db_file = tmp_path / "test_first_rollback.db"

    conn = connect(provider, str(db_file))
    cur = conn.cursor()
    cur.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, username TEXT)")
    cur.execute("INSERT INTO users VALUES (1, 'alice')")
    cur.execute("INSERT INTO users VALUES (2, 'bob')")

    conn.rollback()

    cur.execute("SELECT * FROM users")
    users = cur.fetchall()

    assert users == []
    conn.close()


@pytest.mark.parametrize("timeout_kwargs", [{}, {"timeout": 5.0}])
@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_writer_waits_for_lock_held_by_another_connection(provider, timeout_kwargs, tmp_path):
    db_file = str(tmp_path / "busy.db")
    holder = connect(provider, db_file, isolation_level=None)
    holder.execute("CREATE TABLE t (x)")
    holder.execute("BEGIN IMMEDIATE")
    holder.execute("INSERT INTO t VALUES (1)")

    errors = []

    def write():
        writer = connect(provider, db_file, isolation_level=None, **timeout_kwargs)
        try:
            writer.execute("INSERT INTO t VALUES (2)")
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)
        writer.close()

    writer_thread = threading.Thread(target=write)
    writer_thread.start()
    time.sleep(0.3)
    holder.execute("COMMIT")
    writer_thread.join()

    assert errors == []
    assert holder.execute("SELECT x FROM t ORDER BY x").fetchall() == [(1,), (2,)]
    holder.close()


@pytest.mark.parametrize(
    "timeout, busy_timeout",
    [
        (10.0, 10000),
        (0.0015, 1),
        (-1, 0),
        (float("nan"), 0),
        (float("-inf"), 0),
    ],
)
@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_timeout_sets_busy_timeout_in_milliseconds(provider, timeout, busy_timeout):
    conn = connect(provider, ":memory:", timeout=timeout)
    assert conn.execute("PRAGMA busy_timeout").fetchall() == [(busy_timeout,)]
    conn.close()


# sqlite3 converts these with a C `(int)` cast, which is undefined for values
# that do not fit: x86-64 gives 0 and arm64 gives 2147483647. Turso always
# waits as long as an int allows.
@pytest.mark.parametrize("timeout", [float("inf"), 2e16, 1e30])
def test_timeout_too_large_for_int_waits_longest_possible(timeout):
    conn = turso.connect(":memory:", timeout=timeout)
    assert conn.execute("PRAGMA busy_timeout").fetchall() == [(2147483647,)]
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_timeout_is_second_positional_parameter(provider):
    module = turso if provider == "turso" else sqlite3
    conn = module.connect(":memory:", 10.0)
    assert conn.execute("PRAGMA busy_timeout").fetchall() == [(10000,)]
    conn.close()


@pytest.mark.parametrize("timeout", [0, -1, 0.2])
@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_writer_gives_up_after_timeout(provider, timeout, tmp_path):
    db_file = str(tmp_path / "busy.db")
    holder = connect(provider, db_file, isolation_level=None)
    holder.execute("CREATE TABLE t (x)")
    writer = connect(provider, db_file, isolation_level=None, timeout=timeout)

    module = turso if provider == "turso" else sqlite3
    holder.execute("BEGIN IMMEDIATE")
    start = time.monotonic()
    with pytest.raises(module.OperationalError, match="database is locked"):
        writer.execute("INSERT INTO t VALUES (1)")
    elapsed = time.monotonic() - start

    assert elapsed >= timeout
    assert elapsed < 3
    holder.execute("ROLLBACK")
    writer.close()
    holder.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_with_statement(provider):
    with connect(provider, "tests/database.db") as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT MAX(id) FROM users")

        max_id = cursor.fetchone()

        assert max_id
        assert max_id == (2,)


# DB-API 2.0 tests


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_cursor_description(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, name TEXT, value REAL)")
    cursor.execute("INSERT INTO test VALUES (1, 'test', 3.14)")
    cursor.execute("SELECT * FROM test")

    assert cursor.description is not None
    assert len(cursor.description) == 3
    assert cursor.description[0][0] == "id"
    assert cursor.description[1][0] == "name"
    assert cursor.description[2][0] == "value"

    conn.close()


@pytest.mark.parametrize(
    "alter",
    [
        "ALTER TABLE t DROP COLUMN other",
        "ALTER TABLE t ADD COLUMN extra DEFAULT 'e'",
        "ALTER TABLE t RENAME COLUMN other TO renamed",
    ],
)
def test_cursor_description_matches_rows_after_schema_change(alter):
    conn = connect("turso", ":memory:")
    sqlite_conn = connect("sqlite3", ":memory:")
    for c in (conn, sqlite_conn):
        c.execute("CREATE TABLE t (a, other, b)")
        c.execute("INSERT INTO t VALUES ('a0', 'd', 'b0')")
        c.commit()
    conn.row_factory = turso.Row
    sqlite_conn.row_factory = sqlite3.Row

    cursor = conn.execute("SELECT * FROM t")
    conn.execute(alter)
    # sqlite3 takes the first step in execute(), and SQLite 3.55 refuses DROP COLUMN
    # while that read is active. So sqlite3 runs its SELECT after the change.
    sqlite_conn.execute(alter)
    sqlite_cursor = sqlite_conn.execute("SELECT * FROM t")

    row = cursor.fetchone()
    expected = sqlite_cursor.fetchone()
    assert cursor.description == sqlite_cursor.description
    assert (row.keys(), tuple(row)) == (expected.keys(), tuple(expected))
    assert (row["a"], row["b"]) == ("a0", "b0")
    conn.close()
    sqlite_conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_cursor_rowcount_insert(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, name TEXT)")
    cursor.execute("INSERT INTO test VALUES (1, 'alice'), (2, 'bob'), (3, 'charlie')")

    assert cursor.rowcount == 3

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_cursor_rowcount_update(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, name TEXT)")
    cursor.execute("INSERT INTO test VALUES (1, 'alice'), (2, 'bob')")
    cursor.execute("UPDATE test SET name = 'updated' WHERE id = 1")

    assert cursor.rowcount == 1

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_cursor_rowcount_delete(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, name TEXT)")
    cursor.execute("INSERT INTO test VALUES (1, 'alice'), (2, 'bob'), (3, 'charlie')")
    cursor.execute("DELETE FROM test WHERE id > 1")

    assert cursor.rowcount == 2

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_cursor_fetchmany(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER)")
    cursor.execute("INSERT INTO test VALUES (1), (2), (3), (4), (5)")
    cursor.execute("SELECT * FROM test")

    cursor.arraysize = 2
    rows = cursor.fetchmany()
    assert len(rows) == 2
    assert rows == [(1,), (2,)]

    rows = cursor.fetchmany(3)
    assert len(rows) == 3
    assert rows == [(3,), (4,), (5,)]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_cursor_iterator(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER)")
    cursor.execute("INSERT INTO test VALUES (1), (2), (3)")
    cursor.execute("SELECT * FROM test")

    rows = list(cursor)
    assert rows == [(1,), (2,), (3,)]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_cursor_close(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER)")
    cursor.close()

    with pytest.raises(Exception):
        cursor.execute("SELECT * FROM test")

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_connection_execute(provider):
    conn = connect(provider, ":memory:")
    conn.execute("CREATE TABLE test (id INTEGER, name TEXT)")
    cursor = conn.execute("INSERT INTO test VALUES (?, ?)", (1, "alice"))

    assert cursor.rowcount == 1

    cursor = conn.execute("SELECT * FROM test")
    rows = cursor.fetchall()
    assert rows == [(1, "alice")]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_connection_executemany(provider):
    conn = connect(provider, ":memory:")
    conn.execute("CREATE TABLE test (id INTEGER, name TEXT)")

    data = [(1, "alice"), (2, "bob"), (3, "charlie")]
    cursor = conn.executemany("INSERT INTO test VALUES (?, ?)", data)

    assert cursor.rowcount == 3

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_connection_executescript(provider):
    conn = connect(provider, ":memory:")
    script = """
        CREATE TABLE test (id INTEGER, name TEXT);
        INSERT INTO test VALUES (1, 'alice');
        INSERT INTO test VALUES (2, 'bob');
    """
    conn.executescript(script)

    cursor = conn.execute("SELECT * FROM test")
    rows = cursor.fetchall()
    assert len(rows) == 2

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_row_factory(provider):
    conn = connect(provider, ":memory:")
    conn.row_factory = turso.Row if provider == "turso" else sqlite3.Row

    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, name TEXT)")
    cursor.execute("INSERT INTO test VALUES (1, 'alice')")
    cursor.execute("SELECT * FROM test")

    row = cursor.fetchone()
    assert row["id"] == 1
    assert row["name"] == "alice"
    assert row[0] == 1
    assert row[1] == "alice"

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_row_factory_keys(provider):
    conn = connect(provider, ":memory:")
    conn.row_factory = turso.Row if provider == "turso" else sqlite3.Row

    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, name TEXT, value REAL)")
    cursor.execute("INSERT INTO test VALUES (1, 'alice', 3.14)")
    cursor.execute("SELECT * FROM test")

    row = cursor.fetchone()
    keys = row.keys()
    assert keys == ["id", "name", "value"]

    conn.close()


def test_stdlib_sqlite3_row_factory_rejected():
    """sqlite3.Row cannot work with turso cursors (its C constructor requires a
    real sqlite3.Cursor), so fetching raises an error that points at turso.Row
    instead of the cryptic C-level TypeError."""
    conn = turso.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute("CREATE TABLE t (id INTEGER, name TEXT)")
    conn.execute("INSERT INTO t VALUES (1, 'alice')")
    with pytest.raises(TypeError, match="turso.Row"):
        conn.execute("SELECT * FROM t").fetchone()
    conn.close()


def test_stdlib_sqlite3_row_subclass_rejected_on_cursor():
    """Rejection also applies to per-cursor assignment and sqlite3.Row subclasses."""
    conn = turso.connect(":memory:")

    class SubRow(sqlite3.Row):
        pass

    cur = conn.cursor()
    cur.execute("CREATE TABLE t (id INTEGER)")
    cur.execute("INSERT INTO t VALUES (1)")
    cur.row_factory = SubRow
    cur.execute("SELECT * FROM t")
    with pytest.raises(TypeError, match="turso.Row"):
        cur.fetchall()
    conn.close()


def test_turso_row_factory_works_where_stdlib_row_is_rejected():
    """turso.Row is the supported replacement and provides the same interface."""
    conn = turso.connect(":memory:")
    conn.row_factory = turso.Row
    conn.execute("CREATE TABLE t (id INTEGER, name TEXT)")
    conn.execute("INSERT INTO t VALUES (1, 'alice')")
    row = conn.execute("SELECT * FROM t").fetchone()
    assert row["id"] == 1
    assert row["name"] == "alice"
    assert row[0] == 1
    assert row.keys() == ["id", "name"]
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_parameterized_query(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, name TEXT)")
    cursor.execute("INSERT INTO test VALUES (?, ?)", (1, "alice"))
    cursor.execute("INSERT INTO test VALUES (?, ?)", (2, "bob"))

    cursor.execute("SELECT * FROM test WHERE id = ?", (1,))
    row = cursor.fetchone()
    assert row == (1, "alice")

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_int_parameter_outside_64_bit_range_is_rejected(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE ids (ext INTEGER UNIQUE)")
    for value in (2**63, 2**63 + 1, -(2**63) - 1):
        with pytest.raises(OverflowError, match="Python int too large to convert to SQLite INTEGER"):
            cursor.execute("INSERT INTO ids VALUES (?)", (value,))

    cursor.execute("INSERT INTO ids VALUES (?)", (2**63 - 1,))
    cursor.execute("INSERT INTO ids VALUES (?)", (-(2**63),))
    cursor.execute("SELECT ext, typeof(ext) FROM ids ORDER BY ext")
    assert cursor.fetchall() == [(-(2**63), "integer"), (2**63 - 1, "integer")]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_decimal_parameter_is_rejected(provider):
    import decimal

    module = turso if provider == "turso" else sqlite3
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE t (x)")
    with pytest.raises(module.DatabaseError):
        cursor.execute("INSERT INTO t VALUES (?)", (decimal.Decimal("12345678901234567.89"),))

    cursor.execute("SELECT count(*) FROM t")
    assert cursor.fetchone() == (0,)

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
@pytest.mark.parametrize(
    "sql",
    [
        "selec 1",
        "SELECT * FROM nosuch",
        "INSERT INTO t VALUES (1, 2) ON CONFLICT (a) DO UPDATE SET b = 3",
        "SELECT 'a' LIKE 'a' ESCAPE 'xx'",
        "SELECT 'a' LIKE printf('%.*c', 50001, 'a')",
        "SELECT 'a' GLOB printf('%.*c', 50001, 'a')",
        "SELECT json_object(1, 2)",
        "SELECT json_set('{}', '$.a')",
        "SELECT json_insert('{}', '$.a')",
        "SELECT json_replace('{}', '$.a')",
    ],
)
def test_sql_error_raises_operational_error(provider, sql):
    module = turso if provider == "turso" else sqlite3
    conn = connect(provider, ":memory:")
    conn.execute("CREATE TABLE t (a, b)")
    with pytest.raises(module.OperationalError):
        conn.execute(sql).fetchall()
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
@pytest.mark.parametrize(
    "parameters",
    [([1],), (object(),), {"a": [1]}, 5, None, {1}, (x for x in [1])],
    ids=["list", "object", "named-list", "not-a-sequence", "none", "set", "generator"],
)
def test_unsupported_parameter_raises_programming_error(provider, parameters):
    module = turso if provider == "turso" else sqlite3
    conn = connect(provider, ":memory:")
    sql = "SELECT :a" if isinstance(parameters, dict) else "SELECT ?"
    with pytest.raises(module.ProgrammingError):
        conn.execute(sql, parameters)
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
@pytest.mark.parametrize(
    "sql, parameters, message",
    [
        ("SELECT ?, ?", (1,), "uses 2, and there are 1 supplied"),
        ("SELECT ?", (1, 2), "uses 1, and there are 2 supplied"),
        ("SELECT ?", (), "uses 1, and there are 0 supplied"),
        ("SELECT 1", (1,), "uses 0, and there are 1 supplied"),
        ("SELECT ?3", (1,), "uses 3, and there are 1 supplied"),
        ("SELECT :a, :b", {"a": 1}, "binding parameter :b"),
        ("SELECT :x", {":x": 1}, "binding parameter :x"),
        ("SELECT ?1, ?2", {"1": "ONE"}, "binding parameter :2"),
        ("SELECT ?", {"x": 1}, "Binding 1 has no name"),
        ("SELECT :a, ?", {"a": 1}, "Binding 2 has no name"),
    ],
)
def test_parameters_not_matching_placeholders_raise_programming_error(provider, sql, parameters, message):
    module = turso if provider == "turso" else sqlite3
    conn = connect(provider, ":memory:")
    with pytest.raises(module.ProgrammingError, match=message):
        conn.execute(sql, parameters)
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_executemany_with_wrong_number_of_parameters_raises_programming_error(provider):
    module = turso if provider == "turso" else sqlite3
    conn = connect(provider, ":memory:")
    conn.execute("CREATE TABLE t (a, b)")
    with pytest.raises(module.ProgrammingError, match="uses 2, and there are 1 supplied"):
        conn.executemany("INSERT INTO t VALUES (?, ?)", [(1, 2), (3,)])
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_parameters_matching_placeholders_bind_by_index_and_name(provider):
    conn = connect(provider, ":memory:")
    assert conn.execute("SELECT ?3", (1, 2, 3)).fetchall() == [(3,)]
    assert conn.execute("SELECT ?1", {"1": 7}).fetchall() == [(7,)]
    assert conn.execute("SELECT :a, :a, @b", {"a": 1, "b": 2, "unused": 3}).fetchall() == [(1, 1, 2)]
    assert conn.execute("SELECT ?, ?", [1, 2]).fetchall() == [(1, 2)]
    assert conn.execute("SELECT ?", "a").fetchall() == [("a",)]
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_buffer_protocol_parameter_binds_as_blob(provider):
    conn = connect(provider, ":memory:")
    conn.execute("CREATE TABLE t (b BLOB)")
    conn.execute("INSERT INTO t VALUES (?)", (bytearray(b"ab"),))
    conn.executemany("INSERT INTO t VALUES (?)", [(memoryview(b"cd"),)])
    assert conn.execute("SELECT b, typeof(b) FROM t").fetchall() == [(b"ab", "blob"), (b"cd", "blob")]
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_lone_surrogate_parameter_raises_unicode_error(provider):
    conn = connect(provider, ":memory:")
    with pytest.raises(UnicodeEncodeError):
        conn.execute("SELECT ?", ("\ud800",))
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
@pytest.mark.parametrize(
    "use_after_close",
    [
        lambda conn, cursor: conn.execute("SELECT 1"),
        lambda conn, cursor: conn.cursor(),
        lambda conn, cursor: conn.commit(),
        lambda conn, cursor: conn.in_transaction,
        lambda conn, cursor: cursor.execute("SELECT 1"),
        lambda conn, cursor: cursor.fetchall(),
        lambda conn, cursor: cursor.close(),
        lambda conn, cursor: conn.isolation_level,
        lambda conn, cursor: conn.__enter__(),
        lambda conn, cursor: conn.__exit__(None, None, None),
    ],
    ids=[
        "execute",
        "cursor",
        "commit",
        "in_transaction",
        "cursor-execute",
        "cursor-fetchall",
        "cursor-close",
        "isolation_level",
        "enter",
        "exit",
    ],
)
def test_closed_connection_raises_programming_error(provider, use_after_close):
    module = turso if provider == "turso" else sqlite3
    conn = connect(provider, ":memory:")
    cursor = conn.execute("SELECT 1 UNION ALL SELECT 2")
    conn.close()
    with pytest.raises(module.ProgrammingError, match="closed database"):
        use_after_close(conn, cursor)
    conn.close()


def test_every_binding_exception_maps_to_dbapi_error():
    from turso import _turso
    from turso.lib import _map_turso_exception

    exception_classes = [
        value for value in vars(_turso).values() if isinstance(value, type) and issubclass(value, BaseException)
    ]
    assert exception_classes
    for exception_class in exception_classes:
        mapped = _map_turso_exception(exception_class("message"))
        assert isinstance(mapped, turso.Error), exception_class.__name__
        assert str(mapped) == "message"


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_executemany_with_parameters(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, name TEXT)")

    data = [(1, "alice"), (2, "bob"), (3, "charlie")]
    cursor.executemany("INSERT INTO test VALUES (?, ?)", data)

    cursor.execute("SELECT COUNT(*) FROM test")
    count = cursor.fetchone()[0]
    assert count == 3

    conn.close()


# SQL tests


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_subquery(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, value INTEGER)")
    cursor.execute("INSERT INTO test VALUES (1, 10), (2, 20), (3, 30)")

    cursor.execute("SELECT id FROM test WHERE value > (SELECT AVG(value) FROM test)")
    rows = cursor.fetchall()
    assert rows == [(3,)]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_insert_returning(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER PRIMARY KEY, name TEXT)")
    cursor.execute("INSERT INTO test (id, name) VALUES (1, 'alice') RETURNING id, name")

    row = cursor.fetchone()
    assert row == (1, "alice")

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_insert_returning_partial_fetch(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER PRIMARY KEY, name TEXT)")
    cursor.execute("INSERT INTO test (id, name) VALUES (1, 'alice'), (2, 'bob'), (3, 'charlie') RETURNING id, name")

    row = cursor.fetchone()
    assert row == (1, "alice")

    cursor.close()

    cursor = conn.cursor()
    cursor.execute("SELECT COUNT(*) FROM test")
    count = cursor.fetchone()[0]
    assert count == 3

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_conflict_clause_ignore(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER PRIMARY KEY, name TEXT)")
    cursor.execute("INSERT INTO test VALUES (1, 'alice')")
    cursor.execute("INSERT OR IGNORE INTO test VALUES (1, 'bob')")

    cursor.execute("SELECT * FROM test")
    rows = cursor.fetchall()
    assert rows == [(1, "alice")]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_conflict_clause_replace(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER PRIMARY KEY, name TEXT)")
    cursor.execute("INSERT INTO test VALUES (1, 'alice')")
    cursor.execute("INSERT OR REPLACE INTO test VALUES (1, 'bob')")

    cursor.execute("SELECT * FROM test")
    rows = cursor.fetchall()
    assert rows == [(1, "bob")]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_conflict_clause_rollback(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER PRIMARY KEY, name TEXT)")
    cursor.execute("INSERT INTO test VALUES (1, 'alice')")

    try:
        cursor.execute("INSERT OR ROLLBACK INTO test VALUES (1, 'bob')")
    except Exception:
        pass

    cursor.execute("SELECT * FROM test")
    rows = cursor.fetchall()
    assert len(rows) <= 1

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_drop_table(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER)")
    cursor.execute("DROP TABLE test")

    try:
        cursor.execute("SELECT * FROM test")
        assert False, "Table should not exist"
    except Exception:
        pass

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_alter_table_add_column(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER)")
    cursor.execute("INSERT INTO test VALUES (1)")
    cursor.execute("ALTER TABLE test ADD COLUMN name TEXT")
    cursor.execute("UPDATE test SET name = 'alice' WHERE id = 1")

    cursor.execute("SELECT * FROM test")
    row = cursor.fetchone()
    assert row == (1, "alice")

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_alter_table_rename(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER)")
    cursor.execute("INSERT INTO test VALUES (1)")
    cursor.execute("ALTER TABLE test RENAME TO new_test")

    cursor.execute("SELECT * FROM new_test")
    row = cursor.fetchone()
    assert row == (1,)

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_inner_join(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE users (id INTEGER, name TEXT)")
    cursor.execute("CREATE TABLE orders (id INTEGER, user_id INTEGER, item TEXT)")
    cursor.execute("INSERT INTO users VALUES (1, 'alice'), (2, 'bob')")
    cursor.execute("INSERT INTO orders VALUES (1, 1, 'book'), (2, 1, 'pen'), (3, 2, 'notebook')")

    cursor.execute("""
        SELECT users.name, orders.item
        FROM users
        INNER JOIN orders ON users.id = orders.user_id
        WHERE users.id = 1
    """)
    rows = cursor.fetchall()
    assert rows == [("alice", "book"), ("alice", "pen")]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_left_join(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE users (id INTEGER, name TEXT)")
    cursor.execute("CREATE TABLE orders (id INTEGER, user_id INTEGER, item TEXT)")
    cursor.execute("INSERT INTO users VALUES (1, 'alice'), (2, 'bob'), (3, 'charlie')")
    cursor.execute("INSERT INTO orders VALUES (1, 1, 'book'), (2, 2, 'pen')")

    cursor.execute("""
        SELECT users.name, orders.item
        FROM users
        LEFT JOIN orders ON users.id = orders.user_id
    """)
    rows = cursor.fetchall()
    assert len(rows) == 3
    assert ("charlie", None) in rows

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_json_extract(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, data TEXT)")
    cursor.execute('INSERT INTO test VALUES (1, \'{"name": "alice", "age": 30}\')')

    cursor.execute("SELECT json_extract(data, '$.name') FROM test")
    row = cursor.fetchone()
    assert row[0] == "alice"

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_json_array(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("SELECT json_array(1, 2, 3)")

    row = cursor.fetchone()
    assert row[0] == "[1,2,3]"

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_json_object(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("SELECT json_object('name', 'alice', 'age', 30)")

    row = cursor.fetchone()
    assert "alice" in row[0]
    assert "30" in row[0]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_aggregate_functions(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (value INTEGER)")
    cursor.execute("INSERT INTO test VALUES (10), (20), (30), (40)")

    cursor.execute("SELECT AVG(value), SUM(value), MIN(value), MAX(value), COUNT(*) FROM test")
    row = cursor.fetchone()
    assert row == (25.0, 100, 10, 40, 4)

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_group_by(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (category TEXT, value INTEGER)")
    cursor.execute("INSERT INTO test VALUES ('A', 10), ('A', 20), ('B', 30), ('B', 40)")

    cursor.execute("SELECT category, SUM(value) FROM test GROUP BY category")
    rows = cursor.fetchall()
    assert rows == [("A", 30), ("B", 70)]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_having_clause(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (category TEXT, value INTEGER)")
    cursor.execute("INSERT INTO test VALUES ('A', 10), ('A', 20), ('B', 5), ('B', 10)")

    cursor.execute("SELECT category, SUM(value) as total FROM test GROUP BY category HAVING total > 20")
    rows = cursor.fetchall()
    assert rows == [("A", 30)]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_create_view(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, value INTEGER)")
    cursor.execute("INSERT INTO test VALUES (1, 10), (2, 20), (3, 30)")
    cursor.execute("CREATE VIEW test_view AS SELECT id, value * 2 as doubled FROM test")

    cursor.execute("SELECT * FROM test_view WHERE id = 2")
    row = cursor.fetchone()
    assert row == (2, 40)

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_drop_view(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER)")
    cursor.execute("CREATE VIEW test_view AS SELECT * FROM test")
    cursor.execute("DROP VIEW test_view")

    try:
        cursor.execute("SELECT * FROM test_view")
        assert False, "View should not exist"
    except Exception:
        pass

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_with_cte(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, value INTEGER)")
    cursor.execute("INSERT INTO test VALUES (1, 10), (2, 20), (3, 30)")

    cursor.execute("""
        WITH doubled AS (SELECT id, value * 2 as doubled_value FROM test)
        SELECT * FROM doubled WHERE doubled_value > 30
    """)
    rows = cursor.fetchall()
    assert rows == [(2, 40), (3, 60)]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_case_expression(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, value INTEGER)")
    cursor.execute("INSERT INTO test VALUES (1, 10), (2, 20), (3, 30)")

    cursor.execute("""
        SELECT id,
               CASE
                   WHEN value < 15 THEN 'low'
                   WHEN value < 25 THEN 'medium'
                   ELSE 'high'
               END as category
        FROM test
    """)
    rows = cursor.fetchall()
    assert rows == [(1, "low"), (2, "medium"), (3, "high")]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_between_operator(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, value INTEGER)")
    cursor.execute("INSERT INTO test VALUES (1, 10), (2, 20), (3, 30), (4, 40)")

    cursor.execute("SELECT * FROM test WHERE value BETWEEN 15 AND 35")
    rows = cursor.fetchall()
    assert rows == [(2, 20), (3, 30)]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_in_operator(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, name TEXT)")
    cursor.execute("INSERT INTO test VALUES (1, 'alice'), (2, 'bob'), (3, 'charlie')")

    cursor.execute("SELECT * FROM test WHERE name IN ('alice', 'charlie')")
    rows = cursor.fetchall()
    assert rows == [(1, "alice"), (3, "charlie")]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_like_operator(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, name TEXT)")
    cursor.execute("INSERT INTO test VALUES (1, 'alice'), (2, 'bob'), (3, 'alicia')")

    cursor.execute("SELECT * FROM test WHERE name LIKE 'ali%'")
    rows = cursor.fetchall()
    assert len(rows) == 2

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_glob_operator(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, name TEXT)")
    cursor.execute("INSERT INTO test VALUES (1, 'alice'), (2, 'bob'), (3, 'alicia')")

    cursor.execute("SELECT * FROM test WHERE name GLOB 'ali*'")
    rows = cursor.fetchall()
    assert len(rows) == 2

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_exists_operator(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE users (id INTEGER, name TEXT)")
    cursor.execute("CREATE TABLE orders (id INTEGER, user_id INTEGER)")
    cursor.execute("INSERT INTO users VALUES (1, 'alice'), (2, 'bob')")
    cursor.execute("INSERT INTO orders VALUES (1, 1)")

    cursor.execute("""
        SELECT name FROM users
        WHERE EXISTS (SELECT 1 FROM orders WHERE orders.user_id = users.id)
    """)
    rows = cursor.fetchall()
    assert rows == [("alice",)]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_transaction_begin_commit(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, value TEXT)")

    cursor.execute("BEGIN")
    cursor.execute("INSERT INTO test VALUES (1, 'test')")
    cursor.execute("COMMIT")

    cursor.execute("SELECT * FROM test")
    rows = cursor.fetchall()
    assert rows == [(1, "test")]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_transaction_begin_rollback(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, value TEXT)")

    cursor.execute("BEGIN")
    cursor.execute("INSERT INTO test VALUES (2, 'rollback')")
    cursor.execute("ROLLBACK")

    cursor.execute("SELECT * FROM test")
    rows = cursor.fetchall()
    assert rows == []

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_multiple_cursors_same_connection(provider):
    conn = connect(provider, ":memory:")
    cursor1 = conn.cursor()
    cursor2 = conn.cursor()

    cursor1.execute("CREATE TABLE test (id INTEGER)")
    cursor1.execute("INSERT INTO test VALUES (1), (2)")

    cursor2.execute("SELECT * FROM test")
    rows = cursor2.fetchall()
    assert len(rows) == 2

    cursor1.close()
    cursor2.close()
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_cursor_description_before_execute(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()

    assert cursor.description is None

    cursor.execute("CREATE TABLE test (id INTEGER)")
    cursor.execute("SELECT * FROM test")

    assert cursor.description is not None

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_cursor_arraysize_default(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()

    assert cursor.arraysize == 1

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_empty_fetchall(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER)")
    cursor.execute("SELECT * FROM test")

    rows = cursor.fetchall()
    assert rows == []

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_empty_fetchone(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER)")
    cursor.execute("SELECT * FROM test")

    row = cursor.fetchone()
    assert row is None

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_empty_fetchmany(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER)")
    cursor.execute("SELECT * FROM test")

    rows = cursor.fetchmany(5)
    assert rows == []

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_unicode_data(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, text TEXT)")
    cursor.execute("INSERT INTO test VALUES (?, ?)", (1, "Hello 世界 🌍"))

    cursor.execute("SELECT text FROM test")
    row = cursor.fetchone()
    assert row[0] == "Hello 世界 🌍"

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_null_values(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, value TEXT)")
    cursor.execute("INSERT INTO test VALUES (1, NULL)")

    cursor.execute("SELECT * FROM test")
    row = cursor.fetchone()
    assert row == (1, None)

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_blob_data(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, data BLOB)")

    blob_data = b"\x00\x01\x02\x03\x04"
    cursor.execute("INSERT INTO test VALUES (?, ?)", (1, blob_data))

    cursor.execute("SELECT data FROM test")
    row = cursor.fetchone()
    assert row[0] == blob_data

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_binary_constructor(provider):
    module = turso if provider == "turso" else sqlite3
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, data BLOB)")

    blob_data = b"\x00\x01\x02\x03\x04"
    binary = module.Binary(blob_data)
    assert isinstance(binary, memoryview)
    cursor.execute("INSERT INTO test VALUES (?, ?)", (1, binary))

    cursor.execute("SELECT data FROM test")
    row = cursor.fetchone()
    assert row[0] == blob_data

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_bytearray_and_memoryview_blob_parameters(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, data BLOB)")

    blob_data = b"\x00\x01\x02\x03\x04"
    cursor.execute("INSERT INTO test VALUES (?, ?)", (1, bytearray(blob_data)))
    cursor.execute("INSERT INTO test VALUES (?, ?)", (2, memoryview(blob_data)))
    cursor.execute("INSERT INTO test VALUES (?, ?)", (3, memoryview(blob_data)[1:4]))

    cursor.execute("SELECT data, typeof(data) FROM test ORDER BY id")
    assert cursor.fetchall() == [
        (blob_data, "blob"),
        (blob_data, "blob"),
        (b"\x01\x02\x03", "blob"),
    ]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_array_blob_parameter(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (data BLOB)")

    values = array.array("i", [1, 2, 3])
    cursor.execute("INSERT INTO test VALUES (?)", (values,))

    cursor.execute("SELECT data, typeof(data) FROM test")
    assert cursor.fetchall() == [(values.tobytes(), "blob")]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_limit_offset(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER)")
    cursor.execute("INSERT INTO test VALUES (1), (2), (3), (4), (5)")

    cursor.execute("SELECT * FROM test LIMIT 2 OFFSET 2")
    rows = cursor.fetchall()
    assert rows == [(3,), (4,)]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_order_by_desc(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, value INTEGER)")
    cursor.execute("INSERT INTO test VALUES (1, 30), (2, 10), (3, 20)")

    cursor.execute("SELECT * FROM test ORDER BY value DESC")
    rows = cursor.fetchall()
    assert rows == [(1, 30), (3, 20), (2, 10)]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_distinct(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (value TEXT)")
    cursor.execute("INSERT INTO test VALUES ('a'), ('b'), ('a'), ('c'), ('b')")

    cursor.execute("SELECT DISTINCT value FROM test ORDER BY value")
    rows = cursor.fetchall()
    assert rows == [("a",), ("b",), ("c",)]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_coalesce_function(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, a TEXT, b TEXT)")
    cursor.execute("INSERT INTO test VALUES (1, NULL, 'fallback'), (2, 'value', 'fallback')")

    cursor.execute("SELECT COALESCE(a, b) FROM test ORDER BY id")
    rows = cursor.fetchall()
    assert rows == [("fallback",), ("value",)]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_union_operator(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE t1 (value INTEGER)")
    cursor.execute("CREATE TABLE t2 (value INTEGER)")
    cursor.execute("INSERT INTO t1 VALUES (1), (2)")
    cursor.execute("INSERT INTO t2 VALUES (2), (3)")

    cursor.execute("SELECT value FROM t1 UNION SELECT value FROM t2")
    rows = cursor.fetchall()
    assert len(rows) == 3

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_union_all_operator(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE t1 (value INTEGER)")
    cursor.execute("CREATE TABLE t2 (value INTEGER)")
    cursor.execute("INSERT INTO t1 VALUES (1), (2)")
    cursor.execute("INSERT INTO t2 VALUES (2), (3)")

    cursor.execute("SELECT value FROM t1 UNION ALL SELECT value FROM t2")
    rows = cursor.fetchall()
    assert len(rows) == 4

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_is_null_operator(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, value TEXT)")
    cursor.execute("INSERT INTO test VALUES (1, 'a'), (2, NULL), (3, 'c')")

    cursor.execute("SELECT id FROM test WHERE value IS NULL")
    rows = cursor.fetchall()
    assert rows == [(2,)]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_is_not_null_operator(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, value TEXT)")
    cursor.execute("INSERT INTO test VALUES (1, 'a'), (2, NULL), (3, 'c')")

    cursor.execute("SELECT id FROM test WHERE value IS NOT NULL ORDER BY id")
    rows = cursor.fetchall()
    assert rows == [(1,), (3,)]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_not_in_operator(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, name TEXT)")
    cursor.execute("INSERT INTO test VALUES (1, 'alice'), (2, 'bob'), (3, 'charlie')")

    cursor.execute("SELECT * FROM test WHERE name NOT IN ('alice', 'charlie') ORDER BY id")
    rows = cursor.fetchall()
    assert rows == [(2, "bob")]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_not_exists_operator(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE users (id INTEGER, name TEXT)")
    cursor.execute("CREATE TABLE orders (id INTEGER, user_id INTEGER)")
    cursor.execute("INSERT INTO users VALUES (1, 'alice'), (2, 'bob')")
    cursor.execute("INSERT INTO orders VALUES (1, 1)")

    cursor.execute("""
        SELECT name FROM users
        WHERE NOT EXISTS (SELECT 1 FROM orders WHERE orders.user_id = users.id)
    """)
    rows = cursor.fetchall()
    assert rows == [("bob",)]

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_substr_function(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("SELECT substr('Hello World', 1, 5)")

    row = cursor.fetchone()
    assert row[0] == "Hello"

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_length_function(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("SELECT length('Hello')")

    row = cursor.fetchone()
    assert row[0] == 5

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_upper_lower_functions(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("SELECT upper('hello'), lower('WORLD')")

    row = cursor.fetchone()
    assert row == ("HELLO", "world")

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_trim_functions(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("SELECT trim('  hello  '), ltrim('  hello'), rtrim('hello  ')")

    row = cursor.fetchone()
    assert row == ("hello", "hello", "hello")

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_replace_function(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("SELECT replace('Hello World', 'World', 'Python')")

    row = cursor.fetchone()
    assert row[0] == "Hello Python"

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_abs_function(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("SELECT abs(-42), abs(42)")

    row = cursor.fetchone()
    assert row == (42, 42)

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_typeof_function(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("SELECT typeof(123), typeof('text'), typeof(NULL), typeof(3.14)")

    row = cursor.fetchone()
    assert row == ("integer", "text", "null", "real")

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_create_table_if_not_exists(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE IF NOT EXISTS test (id INTEGER)")
    cursor.execute("CREATE TABLE IF NOT EXISTS test (id INTEGER)")

    cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='test'")
    row = cursor.fetchone()
    assert row is not None

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_drop_table_if_exists(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER)")
    cursor.execute("DROP TABLE IF EXISTS test")
    cursor.execute("DROP TABLE IF EXISTS test")

    cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='test'")
    row = cursor.fetchone()
    assert row is None

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_multiple_ctes(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (value INTEGER)")
    cursor.execute("INSERT INTO test VALUES (10), (20), (30)")

    cursor.execute("""
        WITH
            doubled AS (SELECT value * 2 as v FROM test),
            tripled AS (SELECT value * 3 as v FROM test)
        SELECT doubled.v, tripled.v FROM doubled, tripled WHERE doubled.v = 20 AND tripled.v = 30
    """)
    row = cursor.fetchone()
    assert row == (20, 30)

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_nested_subqueries(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, value INTEGER)")
    cursor.execute("INSERT INTO test VALUES (1, 10), (2, 20), (3, 30), (4, 40)")

    cursor.execute("""
        SELECT id FROM test
        WHERE value > (
            SELECT AVG(value) FROM test
            WHERE value > (SELECT MIN(value) FROM test)
        )
    """)
    rows = cursor.fetchall()
    assert len(rows) > 0

    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_correlated_subquery(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test (id INTEGER, category TEXT, value INTEGER)")
    cursor.execute("INSERT INTO test VALUES (1, 'A', 10), (2, 'A', 20), (3, 'B', 15), (4, 'B', 25)")

    cursor.execute("""
        SELECT t1.id, t1.value
        FROM test t1
        WHERE t1.value > (SELECT AVG(t2.value) FROM test t2 WHERE t2.category = t1.category)
    """)
    rows = cursor.fetchall()
    assert len(rows) == 2

    conn.close()


# Additional tests appended


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_executemany_requires_dml(provider):
    conn = connect(provider, ":memory:")
    cur = conn.cursor()
    with pytest.raises(Exception):
        cur.executemany("SELECT 1", [()])
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_execute_multiple_statements_prohibited(provider):
    conn = connect(provider, ":memory:")
    cur = conn.cursor()
    with pytest.raises(Exception):
        cur.execute("SELECT 1; SELECT 2")
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_description_none_after_insert(provider):
    conn = connect(provider, ":memory:")
    cur = conn.cursor()
    cur.execute("CREATE TABLE test (id INTEGER)")
    cur.execute("INSERT INTO test VALUES (1), (2)")
    assert cur.description is None
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_rowcount_select_is_minus_one(provider):
    conn = connect(provider, ":memory:")
    cur = conn.cursor()
    cur.execute("CREATE TABLE test (id INTEGER)")
    cur.execute("INSERT INTO test VALUES (1), (2)")
    cur.execute("SELECT * FROM test")
    assert cur.rowcount == -1
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_cursor_setinput_output_size_noop(provider):
    conn = connect(provider, ":memory:")
    cur = conn.cursor()
    # Should not raise
    cur.setinputsizes([None])
    cur.setoutputsize(1024, 0)
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_custom_row_factory_callable(provider):
    conn = connect(provider, ":memory:")

    # row factory that returns a dict for each row
    def dict_factory(cursor, row):
        return {cursor.description[i][0]: row[i] for i in range(len(row))}

    conn.row_factory = dict_factory
    cur = conn.cursor()
    cur.execute("CREATE TABLE test (id INTEGER, name TEXT)")
    cur.execute("INSERT INTO test VALUES (1, 'alice')")
    cur.execute("SELECT * FROM test")
    row = cur.fetchone()
    assert isinstance(row, dict)
    assert row["id"] == 1
    assert row["name"] == "alice"
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_iteration_continues_past_row_factory_returning_none(provider):
    conn = connect(provider, ":memory:")
    conn.execute("CREATE TABLE t (x)")
    conn.executemany("INSERT INTO t VALUES (?)", [(1,), (None,), (3,)])
    conn.row_factory = lambda cursor, row: row[0]
    assert [x for x in conn.execute("SELECT x FROM t ORDER BY rowid")] == [1, None, 3]
    assert conn.execute("SELECT x FROM t ORDER BY rowid").fetchall() == [1, None, 3]
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_in_transaction_toggle_with_commit(provider):
    conn = connect(provider, ":memory:")
    cur = conn.cursor()
    cur.execute("CREATE TABLE test (id INTEGER)")
    # Before DML, should not be in a transaction
    assert not conn.in_transaction
    # DML should start a transaction in legacy mode
    cur.execute("INSERT INTO test VALUES (1)")
    assert conn.in_transaction
    conn.commit()
    assert not conn.in_transaction
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO t(nosuch) VALUES (1)",
        "INSERT INTO nosuch VALUES (1)",
        "UPDATE t SET",
        "INSERT INTO t VALUES (1); INSERT INTO t VALUES (2)",
    ],
)
def test_dml_that_fails_to_prepare_does_not_begin_transaction(provider, sql, tmp_path):
    db_file = str(tmp_path / "failed_dml.db")
    conn = connect(provider, db_file)
    conn.execute("CREATE TABLE t(v INTEGER)")
    conn.commit()

    with pytest.raises((sqlite3.Error, turso.Error)):
        conn.execute(sql)
    assert not conn.in_transaction
    assert conn.execute("SELECT count(*) FROM t").fetchone() == (0,)

    # Without an open transaction, a commit from another connection is visible
    other = connect(provider, db_file)
    other.execute("INSERT INTO t VALUES (1)")
    other.commit()
    other.close()
    assert conn.execute("SELECT count(*) FROM t").fetchone() == (1,)
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
@pytest.mark.parametrize("sql", ["INSERT INTO t(nosuch) VALUES (?)", "INSERT INTO nosuch VALUES (?)"])
def test_executemany_that_fails_to_prepare_does_not_begin_transaction(provider, sql):
    conn = connect(provider, ":memory:")
    conn.execute("CREATE TABLE t(v INTEGER)")
    conn.commit()
    with pytest.raises((sqlite3.Error, turso.Error)):
        conn.executemany(sql, [(1,)])
    assert not conn.in_transaction
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_executemany_with_non_iterable_parameters_does_not_begin_transaction(provider):
    conn = connect(provider, ":memory:")
    conn.execute("CREATE TABLE t(v INTEGER)")
    conn.commit()
    with pytest.raises(TypeError):
        conn.executemany("INSERT INTO t VALUES (?)", None)
    assert not conn.in_transaction
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_failed_dml_with_immediate_isolation_does_not_hold_write_lock(provider, tmp_path):
    db_file = str(tmp_path / "failed_dml_immediate.db")
    conn = connect(provider, db_file)
    conn.execute("CREATE TABLE t(v INTEGER)")
    conn.commit()
    conn.isolation_level = "IMMEDIATE"

    with pytest.raises((sqlite3.Error, turso.Error)):
        conn.execute("INSERT INTO t(nosuch) VALUES (1)")
    assert not conn.in_transaction

    other = connect(provider, db_file)
    other.execute("INSERT INTO t VALUES (1)")
    other.commit()
    other.close()
    assert conn.execute("SELECT count(*) FROM t").fetchone() == (1,)
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_isolation_level_none_autocommit(provider, tmp_path):
    db_file = tmp_path / "auto_commit.db"

    if provider == "turso":
        conn = turso.connect(str(db_file), isolation_level=None)
    else:
        conn = sqlite3.connect(str(db_file))
        conn.isolation_level = None

    cur = conn.cursor()
    cur.execute("CREATE TABLE test (id INTEGER)")
    cur.execute("INSERT INTO test VALUES (1)")
    # No explicit commit; in autocommit mode data should persist
    conn.close()

    conn2 = connect(provider, str(db_file))
    cur2 = conn2.cursor()
    cur2.execute("SELECT COUNT(*) FROM test")
    count = cur2.fetchone()[0]
    assert count == 1
    conn2.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_set_isolation_level_none_commits_pending_transaction(provider, tmp_path):
    db_file = str(tmp_path / "switch_isolation_level.db")
    conn = connect(provider, db_file)
    conn.execute("CREATE TABLE t (v INTEGER)")
    conn.execute("INSERT INTO t VALUES (1)")
    assert conn.in_transaction
    conn.isolation_level = None
    assert not conn.in_transaction
    conn.execute("INSERT INTO t VALUES (2)")
    assert not conn.in_transaction
    conn.close()

    conn2 = connect(provider, db_file)
    assert conn2.execute("SELECT v FROM t ORDER BY v").fetchall() == [(1,), (2,)]
    conn2.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_isolation_level_rejects_values_that_are_not_transaction_modes(provider):
    conn = connect(provider, ":memory:")
    conn.execute("CREATE TABLE t (v INTEGER)")
    default_level = conn.isolation_level
    with pytest.raises(ValueError):
        conn.isolation_level = "FOO"
    with pytest.raises(TypeError):
        conn.isolation_level = 1
    assert conn.isolation_level == default_level
    with pytest.raises(ValueError):
        (turso if provider == "turso" else sqlite3).connect(":memory:", isolation_level="FOO")

    for level in ["", "deferred", "Immediate", "EXCLUSIVE"]:
        conn.isolation_level = level
        assert conn.isolation_level == level.upper()
        conn.execute("INSERT INTO t VALUES (1)")
        assert conn.in_transaction
        conn.commit()
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_set_autocommit_true_commits_pending_transaction(provider, tmp_path):
    if provider == "sqlite3" and sys.version_info < (3, 12):
        pytest.skip("sqlite3.Connection.autocommit requires Python 3.12")
    db_file = str(tmp_path / "switch_autocommit.db")
    conn = connect(provider, db_file)
    conn.execute("CREATE TABLE t (v INTEGER)")
    conn.execute("INSERT INTO t VALUES (1)")
    assert conn.in_transaction
    conn.autocommit = True
    assert not conn.in_transaction
    conn.execute("INSERT INTO t VALUES (2)")
    assert not conn.in_transaction
    conn.close()

    conn2 = connect(provider, db_file)
    assert conn2.execute("SELECT v FROM t ORDER BY v").fetchall() == [(1,), (2,)]
    conn2.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_generate_series_virtual_table(provider):
    conn = connect(provider, ":memory:")
    cur = conn.cursor()
    if provider == "turso":
        cur.execute("SELECT value FROM generate_series(1, 3)")
        rows = cur.fetchall()
        assert rows == [(1,), (2,), (3,)]
    else:
        with pytest.raises(Exception):
            cur.execute("SELECT value FROM generate_series(1, 3)")
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_connection_exception_attributes_present(provider):
    conn = connect(provider, ":memory:")
    # Ensure DB-API exception classes are exposed on the connection
    assert issubclass(conn.Error, Exception)
    assert issubclass(conn.DatabaseError, Exception)
    assert issubclass(conn.ProgrammingError, Exception)
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_insert_returning_single_and_multiple_commit_without_consuming(provider):
    # turso.setup_logging(level=logging.DEBUG)
    conn = connect(provider, ":memory:")
    try:
        cur = conn.cursor()
        cur.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)")
        cur.execute(
            "INSERT INTO t(name) VALUES (?), (?) RETURNING id",
            ("bob", "alice"),
        )
        cur.fetchone()
        with pytest.raises(Exception):
            conn.commit()
    finally:
        conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_delete_returning_runs_without_fetching(provider, tmp_path):
    conn = connect(provider, str(tmp_path / "t.db"))
    try:
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        conn.execute("INSERT INTO t(v) VALUES ('a'), ('b'), ('c')")
        conn.commit()
        with conn:
            conn.execute("DELETE FROM t WHERE id > 1 RETURNING id")
        assert conn.execute("SELECT count(*) FROM t").fetchone() == (1,)
        with conn:
            conn.execute("WITH d(i) AS (VALUES (1)) DELETE FROM t WHERE id IN (SELECT i FROM d) RETURNING id")
        assert conn.execute("SELECT count(*) FROM t").fetchone() == (0,)
    finally:
        conn.close()
    conn = connect(provider, str(tmp_path / "t.db"))
    try:
        assert conn.execute("SELECT count(*) FROM t").fetchone() == (0,)
    finally:
        conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_update_returning_commit_without_fetching(provider):
    conn = connect(provider, ":memory:")
    try:
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        conn.execute("INSERT INTO t(v) VALUES ('a'), ('b')")
        conn.commit()
        cur = conn.execute("UPDATE t SET v = 'z' RETURNING id")
        with pytest.raises(Exception, match="SQL statements in progress"):
            conn.commit()
        assert cur.fetchall() == [(1,), (2,)]
        conn.commit()
        assert conn.execute("SELECT v FROM t ORDER BY id").fetchall() == [("z",), ("z",)]
    finally:
        conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_rollback_with_unread_update_returning(provider, tmp_path):
    conn = connect(provider, str(tmp_path / "t.db"))
    try:
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)")
        conn.execute("INSERT INTO t(v) VALUES (1), (2), (3)")
        conn.commit()
        cur = conn.execute("UPDATE t SET v = 0 RETURNING id")
        conn.rollback()
        assert not conn.in_transaction
        assert cur.fetchall() == [(1,), (2,), (3,)]
        cur = conn.execute("DELETE FROM t WHERE id = 2 RETURNING id")
        with pytest.raises(KeyError):
            with conn:
                conn.execute("UPDATE t SET v = 0 RETURNING id")
                raise KeyError
        assert not conn.in_transaction
        assert cur.fetchall() == [(2,)]
        conn.commit()
    finally:
        conn.close()
    conn = connect(provider, str(tmp_path / "t.db"))
    try:
        assert conn.execute("SELECT v FROM t ORDER BY id").fetchall() == [(1,), (2,), (3,)]
    finally:
        conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_write_while_returning_rows_unread(provider):
    conn = connect(provider, ":memory:")
    try:
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)")
        conn.commit()
        cur = conn.execute("INSERT INTO t(v) VALUES (1), (2) RETURNING id")
        conn.execute("INSERT INTO t(v) VALUES (3)")
        conn.cursor().executemany("INSERT INTO t(v) VALUES (?)", [(4,)])
        assert cur.fetchall() == [(1,), (2,)]
        conn.commit()
        assert conn.execute("SELECT v FROM t ORDER BY id").fetchall() == [(1,), (2,), (3,), (4,)]
    finally:
        conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_rollback_with_unread_select(provider, tmp_path):
    conn = connect(provider, str(tmp_path / "t.db"))
    try:
        conn.execute("CREATE TABLE t(v INTEGER)")
        conn.execute("INSERT INTO t VALUES (1), (2), (3)")
        conn.commit()
        conn.execute("INSERT INTO t VALUES (4)")
        cur = conn.execute("SELECT v FROM t")
        conn.rollback()
        assert cur.fetchall() == [(1,), (2,), (3,)]
    finally:
        conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_write_while_endless_select_rows_unread(provider):
    conn = connect(provider, ":memory:")
    try:
        cur = conn.execute("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT x FROM c")
        assert cur.fetchone() == (1,)
        conn.execute("CREATE TABLE t(v INTEGER)")
        conn.cursor().executemany("INSERT INTO t VALUES (?)", [(1,)])
        conn.executescript("INSERT INTO t VALUES (2);")
        assert cur.fetchmany(2) == [(2,), (3,)]
    finally:
        conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_with_block_raises_when_commit_fails(provider, tmp_path):
    conn = connect(provider, str(tmp_path / "t.db"))
    try:
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)")
        conn.execute("INSERT INTO t(v) VALUES (1), (2), (3)")
        conn.commit()
        with pytest.raises(Exception, match="SQL statements in progress"):
            with conn:
                cur = conn.execute("UPDATE t SET v = 0 RETURNING id")
        assert not conn.in_transaction
        assert cur.fetchall() == [(1,), (2,), (3,)]
    finally:
        conn.close()
    conn = connect(provider, str(tmp_path / "t.db"))
    try:
        assert conn.execute("SELECT v FROM t ORDER BY id").fetchall() == [(1,), (2,), (3,)]
    finally:
        conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_pragma_integrity_check(provider):
    conn = connect(provider, ":memory:")
    cursor = conn.cursor()
    cursor.execute("PRAGMA integrity_check")

    # Verify fetchone returns the expected result, not None
    # Bug: missing add_pragma_result_column in translate_integrity_check
    # caused column_count to be 0, making execute() finalize the statement
    # and leaving fetchone() to return None
    row = cursor.fetchone()
    assert row is not None, "PRAGMA integrity_check should return a row"
    assert row == ("ok",)

    conn.close()


def test_encryption_enabled(tmp_path):
    tmp_path = tmp_path / "local.db"
    conn = turso.connect(
        str(tmp_path),
        experimental_features="encryption",
        encryption=turso.EncryptionOpts(
            cipher="aegis256", hexkey="b1bbfda4f589dc9daaf004fe21111e00dc00c98237102f5c7002a5669fc76327"
        ),
    )
    cursor = conn.cursor()
    cursor.execute("create table t(x)")
    cursor.execute("insert into t select 'secret' from generate_series(1, 1024)")
    conn.commit()
    cursor.execute("pragma wal_checkpoint(truncate)").fetchall()
    conn.commit()

    content = open(tmp_path, "rb").read()
    assert len(content) > 16 * 1024
    assert b"secret" not in content


def test_encryption_disabled(tmp_path):
    tmp_path = tmp_path / "local.db"
    conn = turso.connect(
        str(tmp_path),
    )
    cursor = conn.cursor()
    cursor.execute("create table t(x)")
    cursor.execute("insert into t select 'secret' from generate_series(1, 1024)")
    conn.commit()
    cursor.execute("pragma wal_checkpoint(truncate)").fetchall()
    conn.commit()

    content = open(tmp_path, "rb").read()
    assert len(content) > 16 * 1024
    assert b"secret" in content


def test_encryption(tmp_path):
    tmp_path = tmp_path / "local.db"
    hexkey = "b1bbfda4f589dc9daaf004fe21111e00dc00c98237102f5c7002a5669fc76327"
    wrong_key = "aaaaaaa4f589dc9daaf004fe21111e00dc00c98237102f5c7002a5669fc76327"

    conn = turso.connect(
        str(tmp_path),
        experimental_features="encryption",
        encryption=turso.EncryptionOpts(cipher="aegis256", hexkey=hexkey),
    )
    cursor = conn.cursor()
    cursor.execute("create table t(x)")
    cursor.execute("insert into t select 'secret' from generate_series(1, 1024)")
    conn.commit()
    cursor.execute("pragma wal_checkpoint(truncate)").fetchall()
    conn.commit()
    conn.close()

    # verify we can re-open with the same key
    conn2 = turso.connect(
        str(tmp_path),
        experimental_features="encryption",
        encryption=turso.EncryptionOpts(cipher="aegis256", hexkey=hexkey),
    )
    cursor2 = conn2.cursor()
    cursor2.execute("select count(*) from t")
    assert cursor2.fetchone()[0] == 1024
    conn2.close()

    # verify opening with wrong key fails
    with pytest.raises(Exception):
        conn3 = turso.connect(
            str(tmp_path),
            experimental_features="encryption",
            encryption=turso.EncryptionOpts(cipher="aegis256", hexkey=wrong_key),
        )
        cursor3 = conn3.cursor()
        cursor3.execute("select * from t")
        cursor3.fetchone()  # trigger actual data read to cause decryption error

    # verify opening without encryption fails
    with pytest.raises(Exception):
        conn5 = turso.connect(str(tmp_path))
        cursor5 = conn5.cursor()
        cursor5.execute("select * from t")
        cursor5.fetchone()  # trigger actual data read to cause decryption error


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_named_params_update_with_dict(provider):
    conn = connect(provider, ":memory:")
    cur = conn.cursor()
    cur.execute("CREATE TABLE users(name TEXT, email TEXT)")
    cur.execute("INSERT INTO users VALUES ('old', 'alice@example.com')")
    cur.execute(
        "UPDATE users SET name = :name WHERE email = :email",
        {"name": "Alice", "email": "alice@example.com"},
    )
    cur.execute("SELECT name FROM users WHERE email = 'alice@example.com'")
    assert cur.fetchone() == ("Alice",)
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_named_params_reused_placeholder(provider):
    conn = connect(provider, ":memory:")
    cur = conn.cursor()
    cur.execute("SELECT :x + :x", {"x": 7})
    assert cur.fetchone() == (14,)
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_named_params_extra_key_ignored(provider):
    conn = connect(provider, ":memory:")
    cur = conn.cursor()
    cur.execute("SELECT :x", {"x": 1, "unused": 999})
    assert cur.fetchone() == (1,)
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_executemany_named_params_dicts(provider):
    conn = connect(provider, ":memory:")
    cur = conn.cursor()
    cur.execute("CREATE TABLE users(name TEXT, age INTEGER)")
    cur.executemany(
        "INSERT INTO users(name, age) VALUES (:name, :age)",
        [
            {"name": "alice", "age": 31},
            {"name": "bob", "age": 29},
        ],
    )
    cur.execute("SELECT name, age FROM users ORDER BY age DESC")
    assert cur.fetchall() == [("alice", 31), ("bob", 29)]
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_named_params_dict_with_indexed_qmark_is_allowed(provider):
    conn = connect(provider, ":memory:")
    cur = conn.cursor()
    cur.execute("SELECT ?1 + :x", {"1": 2, "x": 3})
    assert cur.fetchone() == (5,)
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_named_params_at_and_dollar_styles(provider):
    conn = connect(provider, ":memory:")
    cur = conn.cursor()
    cur.execute("SELECT @x", {"x": 11})
    assert cur.fetchone() == (11,)
    cur.execute("SELECT $x", {"x": 12})
    assert cur.fetchone() == (12,)
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_named_params_non_string_key_is_ignored(provider):
    conn = connect(provider, ":memory:")
    cur = conn.cursor()
    cur.execute("SELECT :x", {1: "ignored", "x": 7})
    assert cur.fetchone() == (7,)
    conn.close()


# --- Full-text search (Tantivy) ---------------------------------------------
# FTS is Turso-only and gated behind the `index_method` experimental feature.
# It is exposed purely through SQL: `CREATE INDEX ... USING fts (...)` plus the
# fts_match()/fts_score()/fts_highlight() functions.


def _fts_connection():
    conn = turso.connect(":memory:", experimental_features="index_method")
    cur = conn.cursor()
    cur.execute("CREATE TABLE articles (id INTEGER PRIMARY KEY, title TEXT, body TEXT)")
    cur.execute("INSERT INTO articles VALUES (1, 'Rust databases', 'Turso is a SQLite rewrite in Rust')")
    cur.execute("INSERT INTO articles VALUES (2, 'Cooking', 'A recipe for tomato soup')")
    cur.execute("CREATE INDEX fts_articles ON articles USING fts (title, body)")
    return conn, cur


def test_fts_match_filters_rows():
    conn, cur = _fts_connection()
    cur.execute("SELECT id, title FROM articles WHERE fts_match(title, body, 'rust')")
    assert cur.fetchall() == [(1, "Rust databases")]
    # A term present in neither document matches nothing.
    cur.execute("SELECT id FROM articles WHERE fts_match(title, body, 'pizza')")
    assert cur.fetchall() == []
    conn.close()


def test_fts_score_orders_results():
    conn, cur = _fts_connection()
    cur.execute(
        "SELECT id, fts_score(title, body, 'rust') AS score FROM articles "
        "WHERE fts_match(title, body, 'rust') ORDER BY score DESC LIMIT 5"
    )
    rows = cur.fetchall()
    assert [r[0] for r in rows] == [1]
    # Relevance score for a matching row is strictly positive.
    assert rows[0][1] > 0
    conn.close()


def test_fts_highlight_wraps_matched_terms():
    conn, cur = _fts_connection()
    # Signature: fts_highlight(text..., before_tag, after_tag, query)
    cur.execute("SELECT fts_highlight(body, '<b>', '</b>', 'rust') FROM articles WHERE fts_match(title, body, 'rust')")
    assert cur.fetchall() == [("Turso is a SQLite rewrite in <b>Rust</b>",)]
    conn.close()


# ---------------------------------------------------------------------------
# Parameterized batches (turso extension; no sqlite3 equivalent)
# ---------------------------------------------------------------------------


def _batch_connection():
    conn = turso.connect("tests/database.db")
    conn.execute("CREATE TABLE t_batch (id INTEGER PRIMARY KEY, name TEXT)")
    conn.commit()
    return conn


def test_batch_executes_parameterized_statements_in_order():
    conn = _batch_connection()
    results = conn.batch(
        [
            ("INSERT INTO t_batch (name) VALUES (?)", ("Alice",)),
            ("INSERT INTO t_batch (name) VALUES (?)", ("Bob",)),
            "SELECT name FROM t_batch ORDER BY id",
        ]
    )
    assert len(results) == 3
    assert results[0].rowcount == 1
    assert results[0].lastrowid == 1
    # The embedded engine does not report per-statement execution
    # statistics; the serverless driver fills these from the server.
    assert results[0].rows_read is None
    assert results[0].rows_written is None
    assert results[0].query_duration_ms is None
    assert results[1].lastrowid == 2
    select = results[2]
    assert select.description is not None
    assert select.description[0][0] == "name"
    assert select.rows == [("Alice",), ("Bob",)]
    assert select.rowcount == -1
    # The batch is not transactional: the inserts are already committed.
    assert not conn.in_transaction
    conn.close()

    conn = turso.connect("tests/database.db")
    assert conn.execute("SELECT COUNT(*) FROM t_batch").fetchone() == (2,)
    conn.close()


def test_batch_error_identifies_the_failing_statement():
    conn = _batch_connection()
    with pytest.raises(turso.DatabaseError, match="batch statement 1 failed") as excinfo:
        conn.batch(
            [
                ("INSERT INTO t_batch (name) VALUES (?)", ("Alice",)),
                ("INSERT INTO no_such_table VALUES (?)", (2,)),
                ("INSERT INTO t_batch (name) VALUES (?)", ("Carol",)),
            ]
        )
    assert excinfo.value.batch_index == 1
    # One entry per statement: the completed first statement's result,
    # None for the failing and skipped ones.
    partial = excinfo.value.batch_results
    assert len(partial) == 3
    assert partial[0].rowcount == 1
    assert partial[1] is None
    assert partial[2] is None
    # The statement before the failing one keeps its effect, and the one
    # after it never ran.
    assert conn.execute("SELECT COUNT(*) FROM t_batch").fetchone() == (1,)
    conn.close()


@pytest.mark.parametrize("mode", [None, "immediate"])
def test_batch_validates_every_parameter_before_execution(mode):
    conn = _batch_connection()
    with pytest.raises(turso.DatabaseError, match="batch statement 1 failed") as excinfo:
        conn.batch(
            [
                ("INSERT INTO t_batch (name) VALUES (?)", ("Alice",)),
                ("INSERT INTO t_batch (name) VALUES (?)", (object(),)),
            ],
            mode=mode,
        )
    assert excinfo.value.batch_index == 1
    assert excinfo.value.batch_results == []
    assert conn.execute("SELECT COUNT(*) FROM t_batch").fetchone() == (0,)
    assert not conn.in_transaction
    conn.close()


@pytest.mark.parametrize("mode", [None, "immediate"])
def test_batch_rejects_infinity_before_execution(mode):
    conn = _batch_connection()
    with pytest.raises(ValueError, match="infinite float") as excinfo:
        conn.batch(
            [
                ("INSERT INTO t_batch (name) VALUES (?)", ("Alice",)),
                ("INSERT INTO t_batch (name) VALUES (?)", (float("inf"),)),
            ],
            mode=mode,
        )
    assert excinfo.value.batch_index == 1
    assert excinfo.value.batch_results == []
    assert conn.execute("SELECT COUNT(*) FROM t_batch").fetchone() == (0,)
    assert not conn.in_transaction
    conn.close()


def test_batch_joins_an_open_transaction():
    conn = _batch_connection()
    conn.execute("BEGIN")
    conn.batch(
        [
            ("INSERT INTO t_batch (name) VALUES (?)", ("Alice",)),
            ("INSERT INTO t_batch (name) VALUES (?)", ("Bob",)),
        ]
    )
    assert conn.in_transaction
    conn.rollback()
    assert conn.execute("SELECT COUNT(*) FROM t_batch").fetchone() == (0,)
    conn.close()


def test_batch_mode_commits_atomically():
    conn = _batch_connection()
    results = conn.batch(
        [
            ("INSERT INTO t_batch (name) VALUES (?)", ("Alice",)),
            ("INSERT INTO t_batch (name) VALUES (?)", ("Bob",)),
        ],
        mode="immediate",
    )
    assert len(results) == 2
    assert not conn.in_transaction
    assert conn.execute("SELECT COUNT(*) FROM t_batch").fetchone() == (2,)
    conn.close()


def test_batch_mode_rolls_back_on_failure():
    conn = _batch_connection()
    with pytest.raises(turso.DatabaseError) as excinfo:
        conn.batch(
            [
                ("INSERT INTO t_batch (name) VALUES (?)", ("Alice",)),
                ("INSERT INTO no_such_table VALUES (?)", (2,)),
            ],
            mode="immediate",
        )
    assert excinfo.value.batch_index == 1
    assert not conn.in_transaction
    # The rollback undid the first insert.
    assert conn.execute("SELECT COUNT(*) FROM t_batch").fetchone() == (0,)
    conn.close()


@pytest.mark.parametrize(
    "sql",
    [
        "BEGIN",
        "COMMIT",
        "END",
        "ROLLBACK",
        "SAVEPOINT batch_savepoint",
        "RELEASE batch_savepoint",
        "; /* empty statement */ COMMIT",
        "\ufeffCOMMIT",
    ],
)
def test_batch_mode_rejects_transaction_control_before_begin(sql):
    conn = _batch_connection()
    with pytest.raises(
        turso.ProgrammingError, match="transaction-control SQL is not allowed"
    ) as excinfo:
        conn.batch([sql], mode="immediate")
    assert excinfo.value.batch_index == 0
    assert excinfo.value.batch_results == []
    assert not conn.in_transaction
    conn.close()


def test_batch_preserves_rollback_failure_on_primary_error():
    conn = _batch_connection()
    execute_transaction_sql = conn._exec_ddl_only

    def fail_rollback(sql):
        if sql == "ROLLBACK":
            raise turso.OperationalError("rollback failed")
        execute_transaction_sql(sql)

    conn._exec_ddl_only = fail_rollback
    with pytest.raises(turso.DatabaseError) as excinfo:
        conn.batch(
            [
                ("INSERT INTO t_batch (name) VALUES (?)", ("Alice",)),
                ("INSERT INTO no_such_table VALUES (?)", (2,)),
            ],
            mode="immediate",
        )
    assert excinfo.value.batch_index == 1
    assert len(excinfo.value.batch_results) == 2
    assert isinstance(excinfo.value.rollback_error, turso.OperationalError)
    assert str(excinfo.value.rollback_error) == "rollback failed"

    conn._exec_ddl_only = execute_transaction_sql
    conn.rollback()
    conn.close()


def test_batch_describes_the_rows_after_schema_change():
    conn = _batch_connection()
    prepare_first = conn._prepare_first

    # Another process can change the schema between the prepare and the first step
    def prepare_then_alter(sql):
        prepared = prepare_first(sql)
        conn._exec_ddl_only("ALTER TABLE t_batch ADD COLUMN extra DEFAULT 'e'")
        return prepared

    conn.batch(["INSERT INTO t_batch (name) VALUES ('Alice')"])
    conn._prepare_first = prepare_then_alter
    [result] = conn.batch(["SELECT * FROM t_batch"])
    assert [column[0] for column in result.description] == ["id", "name", "extra"]
    assert result.rows == [(1, "Alice", "e")]
    conn.close()


def test_batch_constraint_error_preserves_exception_class():
    conn = _batch_connection()
    conn.execute("CREATE TABLE t_batch_uniq (x UNIQUE)")
    conn.commit()
    with pytest.raises(turso.IntegrityError) as excinfo:
        conn.batch(
            [
                ("INSERT INTO t_batch_uniq VALUES (?)", (1,)),
                ("INSERT INTO t_batch_uniq VALUES (?)", (1,)),
            ]
        )
    assert excinfo.value.batch_index == 1
    conn.close()


def test_empty_batch_returns_no_results():
    conn = _batch_connection()
    assert conn.batch([]) == []
    assert conn.batch([], mode="immediate") == []
    conn.close()


def test_batch_rejects_invalid_mode_and_statements():
    conn = _batch_connection()
    with pytest.raises(turso.ProgrammingError, match="batch mode"):
        conn.batch(["SELECT 1"], mode="bogus")
    with pytest.raises(turso.ProgrammingError, match="batch statement 1"):
        conn.batch(["SELECT 1", 42])
    with pytest.raises(turso.ProgrammingError, match="one statement at a time"):
        conn.batch(["SELECT 1; SELECT 2"])
    conn.close()


@pytest.mark.parametrize("provider", ["sqlite3", "turso"])
def test_datatype_mismatch_raises_integrity_error(provider):
    # CPython's sqlite3 raises IntegrityError for SQLITE_MISMATCH.
    conn = connect(provider, ":memory:")
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INT)")
    conn.execute("INSERT INTO t VALUES (1, 1)")
    with pytest.raises(Exception) as excinfo:
        conn.execute("UPDATE t SET id = NULL")
    assert type(excinfo.value).__name__ == "IntegrityError"
    assert "datatype mismatch" in str(excinfo.value)
    conn.close()
