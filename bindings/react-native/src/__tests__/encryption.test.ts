import { afterEach, expect, test, vi } from 'vitest';
import { Database } from '../Database';
import { SyncOperationResultType, TursoStatus } from '../types';

afterEach(() => vi.unstubAllGlobals());

test.each([
  [undefined, undefined],
  [['encryption'], 'encryption'],
  [['sync_encryption_extra'], 'sync_encryption_extra'],
] as const)('experimental features reach native validation: %j', async (experimental, expectedFeatures) => {
  const create = installProxy();
  const nativeError = new Error('native configuration rejected');
  create.mockImplementationOnce(() => { throw nativeError; });
  await expect(new Database({ path: 'replica.db', localEncryptionKey: '16'.repeat(32),
    remoteEncryption: { cipher: 'aes256gcm' }, experimental: experimental && [...experimental] }).connect()).rejects.toBe(nativeError);
  expect(create).toHaveBeenCalledWith(expect.objectContaining({ experimental_features: expectedFeatures }), expect.anything());
});

function installProxy() {
  const operation = (kind: SyncOperationResultType) => ({
    resume: () => TursoStatus.DONE,
    resultKind: () => kind,
    extractConnection: () => ({}),
  });
  const newSyncDatabase = vi.fn(() => ({
    create: () => operation(SyncOperationResultType.NONE),
    connect: () => operation(SyncOperationResultType.CONNECTION),
  }));
  const newDatabase = vi.fn(() => { throw new Error('Unexpected local-only open'); });
  vi.stubGlobal('__TursoProxy', { newSyncDatabase, newDatabase });
  return newSyncDatabase;
}

test('encrypted bootstrap passes separate local and cloud keys with one cipher', async () => {
  const create = installProxy();
  const localKey = '16'.repeat(32);
  const cloudKey = 'CwsLCwsLCwsLCwsLCwsLCwsLCwsLCwsLCwsLCwsLCws=';
  const db = new Database({ path: 'replica.db', url: 'https://example.invalid',
    experimental: ['sync_encryption' as const], localEncryptionKey: localKey, remoteEncryption: { cipher: 'aes256gcm', key: cloudKey } });
  await db.connect();
  expect(create).toHaveBeenCalledWith(expect.objectContaining({
    encryption_hexkey: localKey, encryption_cipher: 'aes256gcm', experimental_features: 'sync_encryption',
  }), expect.objectContaining({
    remoteEncryptionKey: cloudKey, remoteEncryptionCipher: 'aes256gcm', reservedBytes: 28,
    bootstrapIfEmpty: true,
  }));
});

test('offline encrypted reopen still uses the sync bridge without a cloud key', async () => {
  const create = installProxy();
  await new Database({ path: 'replica.db', experimental: ['sync_encryption' as const], localEncryptionKey: '16'.repeat(32),
    remoteEncryption: { cipher: 'aes256gcm' } }).connect();
  expect(create).toHaveBeenCalledWith(expect.objectContaining({ encryption_cipher: 'aes256gcm' }),
    expect.objectContaining({ remoteUrl: null, remoteEncryptionKey: undefined, bootstrapIfEmpty: false }));
});

test('a local key without the shared cipher is rejected before native creation', async () => {
  const create = installProxy();
  await expect(new Database({ path: 'replica.db', experimental: ['sync_encryption' as const], localEncryptionKey: '16'.repeat(32) }).connect())
    .rejects.toThrow('localEncryptionKey requires remoteEncryption.cipher');
  expect(create).not.toHaveBeenCalled();
});

test('plaintext nullable URLs preserve the bootstrap default and explicit overrides', async () => {
  for (const bootstrapIfEmpty of [undefined, false, true]) {
    const create = installProxy();
    await new Database({ path: 'plain.db', url: () => null, bootstrapIfEmpty }).connect();
    expect(create).toHaveBeenCalledWith(expect.objectContaining({ encryption_hexkey: undefined }),
      expect.objectContaining({ remoteUrl: null, bootstrapIfEmpty: bootstrapIfEmpty ?? true }));
  }
});

const SCHEMA = [
  'CREATE TABLE a (id INTEGER PRIMARY KEY, x INTEGER);',
  'CREATE TABLE b (id INTEGER, y INTEGER);',
  'CREATE TABLE c (id INTEGER);',
  'CREATE TABLE d (id INTEGER, z TEXT);',
  'CREATE INDEX ia ON a (x);',
  'CREATE INDEX ib ON b (y);',
  'CREATE INDEX id ON d (z);',
];
const NON_ASCII = ["INSERT INTO t VALUES ('é');", "INSERT INTO t VALUES ('€');",
  "INSERT INTO t VALUES ('😀');", 'INSERT INTO t VALUES (2);'];

test.each([
  ['leading newline', `\n${SCHEMA.join('\n')}\n`, SCHEMA],
  ['no leading whitespace', SCHEMA.join('\n'), SCHEMA],
  ['non-ASCII text', NON_ASCII.join(' '), NON_ASCII],
])('exec runs each statement once and in order: %s', async (_name, sql, statements) => {
  const executed: string[] = [];
  // Like the native method, tailIdx counts the UTF-8 bytes of the argument.
  const prepareFirst = (text: string) => {
    const statement = text.slice(0, text.indexOf(';') + 1);
    // Fail at the first wrong slice, because a wrong tail can make exec() loop forever.
    expect(statement).toBe(statements[executed.length]);
    return {
      tailIdx: new TextEncoder().encode(statement).length,
      statement: {
        execute: () => { executed.push(statement); return { status: TursoStatus.DONE, rowsChanged: 0 }; },
        reset: () => {},
        finalize: () => TursoStatus.DONE,
      },
    };
  };
  vi.stubGlobal('__TursoProxy', {
    newDatabase: () => ({ open: () => {}, connect: () => ({ prepareFirst, lastInsertRowid: () => 0 }) }),
  });
  const db = new Database({ path: 'local.db' });
  await db.connect();
  await db.exec(sql);
  expect(executed).toEqual(statements);
});
