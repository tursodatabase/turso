# JavaScript driver

`driver.mjs` runs synctest client steps with the JavaScript sync SDK
(`bindings/javascript/sync/packages/native`). The protocol is in `../PROTOCOL.md`.
The driver imports the local build from `dist/promise.js`, not a package from npm.

## Build the SDK

The repository keeps Yarn in `bindings/javascript/.yarn/releases`.

```bash
cd bindings/javascript
node .yarn/releases/yarn-4.9.2.cjs install
node .yarn/releases/yarn-4.9.2.cjs workspace @tursodatabase/database-common build
node .yarn/releases/yarn-4.9.2.cjs workspace @tursodatabase/sync-common build
cd sync/packages/native
npx napi build --platform --esm --manifest-path ../../Cargo.toml --output-dir .   # debug build of sync.*.node
npm exec tsc                                                                       # writes dist/
```

`yarn workspace @tursodatabase/sync build` does the same with the slow
`release-official` profile. `napi build` writes `index.js` and `index.d.ts` again, and
the local `@napi-rs/cli` makes small changes to them. Restore them with
`git checkout -- index.js index.d.ts`; the committed files load the new `sync.*.node`.

## Run

```bash
cargo build --bin tursodb --bin synctest
target/debug/synctest run --runner js testing/synctest/tests
```

## Limits

- The SDK gives one connection for each database. All named connections use this
  connection, so they share transactions. `close` of a connection rolls back the open
  transaction of this shared connection.
- `ungated` is ignored.
