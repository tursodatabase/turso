// Issue #9825: when a batch times out after the server executed it, the driver
// forgets the stream baton. A later ROLLBACK then goes to a new stream and
// succeeds there, while the transaction on the original stream stays open.
// The driver must send the ROLLBACK to the original stream or reject it. The
// fetch below is a stub: it sends only the start of the batch response and
// holds the rest until the request is aborted.
//
// When this test fails, the issue is fixed: change test.failing to test and
// move the test to the normal tests.
import test from 'ava';
import { connect } from '../../dist/index.js';

function heldBody(prefix, signal) {
  return new ReadableStream({
    start(controller) {
      controller.enqueue(new TextEncoder().encode(prefix));
      signal?.addEventListener('abort', () => controller.error(signal.reason));
    },
  });
}

test.serial.failing('issue #9825: ROLLBACK after a batch timeout reaches the original stream or rejects', async t => {
  const requests = [];
  const originalFetch = globalThis.fetch;
  globalThis.fetch = async (url, opts) => {
    const body = JSON.parse(opts.body);
    requests.push(body);
    if (String(url).endsWith('/v3/cursor')) {
      const entries = [
        { baton: 'b1', base_url: null },
        { type: 'step_begin', step: 0, cols: [] },
        { type: 'step_end', affected_row_count: 0, last_insert_rowid: null },
      ];
      return new Response(entries.map(e => JSON.stringify(e)).join('\n') + '\n', { status: 200 });
    }
    if (body.requests[0].type === 'batch') {
      return new Response(heldBody('{"baton":"b1","base_url":null,"results":[', opts.signal), { status: 200 });
    }
    return new Response(JSON.stringify({
      baton: 'b2',
      base_url: null,
      results: [
        { type: 'ok', response: { type: 'sequence' } },
        { type: 'ok', response: { type: 'get_autocommit', is_autocommit: true } },
      ],
    }), { status: 200, headers: { 'Content-Type': 'application/json' } });
  };
  // AbortSignal.timeout() does not keep the event loop alive.
  const keepAlive = setInterval(() => {}, 1000);
  t.teardown(() => { globalThis.fetch = originalFetch; clearInterval(keepAlive); });

  const conn = connect({ url: 'http://fake-host' });
  await conn.run('BEGIN IMMEDIATE');
  await t.throwsAsync(conn.batch(
    [{ sql: 'INSERT INTO pipeline_test VALUES (1)', args: [] }],
    { raw: true },
    { queryTimeout: 100 },
  ));
  let rollbackError;
  try {
    await conn.exec('ROLLBACK');
  } catch (e) {
    rollbackError = e;
  }
  const rollback = requests.find(r => r.requests?.[0]?.type === 'sequence' && r.requests[0].sql === 'ROLLBACK');
  t.true(rollbackError !== undefined || rollback.baton === 'b1');
});
