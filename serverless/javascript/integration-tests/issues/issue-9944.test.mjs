// Issue #9944: Session.batch() reports rowsAffected 0 for a write with
// RETURNING, because decodeBatchStepResult() drops the affected-row count of
// every statement that has result columns. The server sends the count; the
// fetch below is a stub that answers like the server.
//
// When this test fails, the issue is fixed: change test.failing to test and
// move the test to the normal tests.
import test from 'ava';
import { Session } from '../../dist/index.js';

test.serial.failing('issue #9944: batch keeps rowsAffected of a write with RETURNING', async t => {
  const originalFetch = globalThis.fetch;
  globalThis.fetch = async () => new Response(JSON.stringify({
    baton: null,
    base_url: null,
    results: [
      {
        type: 'ok',
        response: {
          type: 'batch',
          result: {
            step_results: [
              { cols: [], rows: [], affected_row_count: 0, last_insert_rowid: null },
              {
                cols: [{ name: 'id', decltype: 'INTEGER' }],
                rows: [[{ type: 'integer', value: '2' }]],
                affected_row_count: 1,
                last_insert_rowid: '2',
              },
            ],
            step_errors: [null, null],
          },
        },
      },
      { type: 'ok', response: { type: 'get_autocommit', is_autocommit: true } },
    ],
  }), { status: 200, headers: { 'Content-Type': 'application/json' } });
  t.teardown(() => { globalThis.fetch = originalFetch; });

  const session = new Session({ url: 'http://fake-host' });
  const results = await session.batch([
    'PRAGMA foreign_keys = ON',
    { sql: 'INSERT INTO example VALUES (?) RETURNING id', args: [2] },
  ]);
  t.deepEqual(results[1].rows.map(row => row.id), [2]);
  t.is(results[1].rowsAffected, 1);
});
