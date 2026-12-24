package turso

import (
	"database/sql"
	"errors"
	"reflect"
	"testing"
)

// Issue #11269: when this passes, remove issueRepro and move the test to a regular test file.
func TestIssue11269(t *testing.T) {
	issueRepro(t, 11269, "issue #11269: the error has no ExtendedCode 2067", func(t testing.TB) {
		db, err := sql.Open("turso", ":memory:")
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer db.Close()
		if _, err := db.Exec("CREATE TABLE t (x INTEGER UNIQUE)"); err != nil {
			t.Fatalf("create: %v", err)
		}
		if _, err := db.Exec("INSERT INTO t VALUES (1)"); err != nil {
			t.Fatalf("insert: %v", err)
		}
		_, err = db.Exec("INSERT INTO t VALUES (1)")
		if err == nil {
			t.Fatalf("the second insert must fail with a UNIQUE constraint error")
		}
		const sqliteConstraintUnique = 2067
		if extendedCode(err) != sqliteConstraintUnique {
			t.Fatalf("issue #11269: the error has no ExtendedCode 2067 (SQLITE_CONSTRAINT_UNIQUE): %v", err)
		}
	})
}

// extendedCode returns the ExtendedCode field of the first error in the chain
// that has one, as in mattn/go-sqlite3. It returns -1 if no error has the field.
func extendedCode(err error) int64 {
	for ; err != nil; err = errors.Unwrap(err) {
		v := reflect.ValueOf(err)
		for v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface {
			v = v.Elem()
		}
		if v.Kind() != reflect.Struct {
			continue
		}
		f := v.FieldByName("ExtendedCode")
		if f.IsValid() && f.CanInt() {
			return f.Int()
		}
	}
	return -1
}
