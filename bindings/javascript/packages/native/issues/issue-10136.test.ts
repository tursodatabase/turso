// Issue #10136: Statement.bind() in the promise API passes the lazy wrapper
// instead of the native statement to bindParams(), so it always throws
// "stmt.bindAt is not a function".
//
// When this test fails, the issue is fixed: change test.fails to test and move
// the test to the normal tests.
import { expect, test } from 'vitest'
import { connect } from '../promise.js'

test.fails("issue #10136: Statement.bind() binds the parameters", async () => {
    const db = await connect(":memory:");
    const stmt = await db.prepare("SELECT ? AS v");
    expect(stmt.bind("second")).toBe(stmt);
    expect(await stmt.get()).toEqual({ v: "second" });
})
