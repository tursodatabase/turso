// Issue #9816: a cursor response that ends cleanly after its header line, with
// no step_end or step_error for the statement, resolves as a success. The
// driver must reject a cursor stream that does not finish the statement. The
// fetch below is a stub that sends only the header line.
//
// When this test fails, the issue is fixed: change test.failing to test and
// move the test to the normal tests.
import test from 'ava';
import { connect } from '../../dist/index.js';

test.serial.failing('issue #9816: a cursor stream with no statement result rejects', async t => {
  const originalFetch = globalThis.fetch;
  globalThis.fetch = async (url) => {
    if (String(url).endsWith('/v3/cursor')) {
      return new Response(JSON.stringify({ baton: 'b1', base_url: null }) + '\n', { status: 200 });
    }
    return new Response(JSON.stringify({
      baton: 'b1',
      base_url: null,
      results: [{ type: 'ok', response: { type: 'get_autocommit', is_autocommit: false } }],
    }), { status: 200, headers: { 'Content-Type': 'application/json' } });
  };
  t.teardown(() => { globalThis.fetch = originalFetch; });

  const conn = connect({ url: 'http://fake-host' });
  await t.throwsAsync(conn.run('INSERT INTO t VALUES (1)'));
});
