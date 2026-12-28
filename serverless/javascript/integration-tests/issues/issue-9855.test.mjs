// Issue #9855: an operation that waits for the connection lock still runs
// after close() or reconnect() returns. After close() it sends its SQL to the
// server. After reconnect() it runs on the new stream, so a write that was
// queued inside a transaction leaves the transaction. The fetch below is a
// stub that holds the first response until the test releases it.
//
// When this test fails, the issue is fixed: change test.failing to test and
// move the test to the normal tests.
import test from 'ava';
import { connect } from '../../dist/index.js';

function cursorBody(baton, autocommit) {
  const entries = [
    { baton, base_url: null },
    { type: 'step_begin', step: 0, cols: [] },
    { type: 'step_end', affected_row_count: 1, last_insert_rowid: null },
  ];
  if (autocommit) {
    entries.push({ type: 'step_begin', step: 1, cols: [] }, { type: 'step_end', affected_row_count: 0 });
  }
  return entries.map(e => JSON.stringify(e)).join('\n') + '\n';
}

// Stubs fetch. The first cursor request waits for `release()`.
function stubFetch(t, autocommit) {
  const requests = [];
  let release;
  const held = new Promise(resolve => { release = resolve; });
  const originalFetch = globalThis.fetch;
  globalThis.fetch = async (url, opts) => {
    const body = JSON.parse(opts.body);
    requests.push(body);
    if (String(url).endsWith('/v3/cursor')) {
      if (requests.length === 1) {
        await held;
      }
      return new Response(cursorBody('b1', autocommit), { status: 200 });
    }
    return new Response(JSON.stringify({
      baton: null,
      base_url: null,
      results: [{ type: 'ok', response: { type: 'close' } }],
    }), { status: 200, headers: { 'Content-Type': 'application/json' } });
  };
  t.teardown(() => { globalThis.fetch = originalFetch; });
  return { requests, release };
}

function sentSql(requests, sql) {
  return requests.filter(r => r.batch?.steps?.some(s => s.stmt.sql === sql));
}

test.serial.failing('issue #9855: an operation queued before close() does not run', async t => {
  const { requests, release } = stubFetch(t, true);
  const conn = connect({ url: 'http://fake-host' });
  const first = conn.run('INSERT INTO t VALUES (1)');
  const queued = conn.run('INSERT INTO t VALUES (2)');
  await new Promise(resolve => setTimeout(resolve, 10));
  await conn.close();
  release();
  await first;
  await queued.catch(() => {});
  t.is(sentSql(requests, 'INSERT INTO t VALUES (2)').length, 0);
});

test.serial.failing('issue #9855: a write queued in a transaction does not move to the new stream on reconnect()', async t => {
  const { requests, release } = stubFetch(t, false);
  const conn = connect({ url: 'http://fake-host' });
  const begin = conn.run('BEGIN');
  const queued = conn.run('INSERT INTO t VALUES (1)');
  await new Promise(resolve => setTimeout(resolve, 10));
  await conn.reconnect();
  release();
  await begin;
  await queued.catch(() => {});
  const inserts = sentSql(requests, 'INSERT INTO t VALUES (1)');
  t.true(inserts.every(r => r.baton === 'b1'));
});
