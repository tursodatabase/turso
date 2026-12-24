// Issue #6732: Database.prepare() is typed as Promise<Statement>, but it
// returns a Statement that has no then(), so db.prepare(sql).then(...)
// throws "then is not a function".
//
// When this test fails, the issue is fixed: change test.fails to test and move
// the test to the normal tests.
import { expect, test } from 'vitest'
import { connect } from '../promise.js'

test.fails("issue #6732: db.prepare(sql).then(...) works", async () => {
    const db = await connect(":memory:");
    const row = await (async () => db.prepare("SELECT 1 AS x").then((stmt) => stmt.get()))();
    expect(row).toEqual({ x: 1 });
})
