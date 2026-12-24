// Issue #13381: a statement that is made before connect() is prepared when it
// is first used, and that step does not wait for the exec lock. So the native
// prepare can run while other work holds the lock.
//
// When this test fails, the issue is fixed: change test.fails to test and move
// the test to the normal tests.
import { expect, test } from 'vitest'
import { Database } from '../promise.js'

test.fails("issue #13381: a lazy prepare waits for the exec lock", async () => {
    const db = new Database(":memory:");
    const native = (db as any).db;
    const execLock = (db as any).execLock;
    const nativePrepare = native.prepare.bind(native);
    let lockHeld = false;
    let preparedWhileLocked = false;
    native.prepare = (sql: string) => {
        if (lockHeld) {
            preparedWhileLocked = true;
        }
        return nativePrepare(sql);
    };
    const stmt = db.prepare("SELECT 1 AS x");
    await execLock.acquire();
    lockHeld = true;
    const row = stmt.get();
    await new Promise((resolve) => setTimeout(resolve, 100));
    lockHeld = false;
    execLock.release();
    expect(await row).toEqual({ x: 1 });
    expect(preparedWhileLocked).toBe(false);
})
