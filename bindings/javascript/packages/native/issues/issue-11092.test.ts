// Issue #11092: Statement.iterate() holds the exec lock of the database until
// the iterator finishes, so a call on the same database inside the loop waits
// for the loop forever. The call must settle, with a result or with an error.
//
// When this test fails, the issue is fixed: change test.fails to test and move
// the test to the normal tests.
import { expect, test } from 'vitest'
import { connect } from '../promise.js'

function settlesWithin(promise: Promise<unknown>, ms: number): Promise<boolean> {
    return Promise.race([
        promise.then(() => true, () => true),
        new Promise<boolean>((resolve) => setTimeout(() => resolve(false), ms)),
    ]);
}

test.fails("issue #11092: a call inside an iterate() loop settles", { timeout: 10000 }, async () => {
    const db = await connect(":memory:");
    await db.exec("CREATE TABLE t (x); INSERT INTO t VALUES (1), (2), (3)");
    const select = await db.prepare("SELECT x FROM t");
    const update = await db.prepare("UPDATE t SET x = x * 10 WHERE x = ?");
    const it = select.iterate();
    try {
        const first = await it.next();
        expect(await settlesWithin(update.run(first.value.x), 2000)).toBe(true);
    } finally {
        await it.return(undefined);
    }
})
