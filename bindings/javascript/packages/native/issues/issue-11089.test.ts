// Issue #11089: a plain object parameter after positional values is not read
// as named parameters. better-sqlite3 binds :a from the object. The other part
// of the issue (a Date or a Map is stored as text) is fixed: such values now
// raise a TypeError.
//
// When this test fails, the issue is fixed: change test.fails to test and move
// the test to the normal tests.
import { expect, test } from 'vitest'
import { connect } from '../promise.js'

test.fails("issue #11089: a plain object after positional values binds named parameters", async () => {
    const db = await connect(":memory:");
    expect(await db.prepare("SELECT ? AS x, :a AS y").get(1, { a: 2 })).toEqual({ x: 1, y: 2 });
})
