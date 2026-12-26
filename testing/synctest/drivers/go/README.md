# synctest Go driver

This program runs the client steps of `synctest run --runner go` with the Go sync SDK
(`bindings/go`). `../PROTOCOL.md` describes the protocol.

Build it from the repository root:

```bash
cargo build -p turso_sync_sdk_kit -p turso_cli -p synctest
go -C testing/synctest/drivers/go build -o ../../../../target/synctest-go-driver .
cargo run -p synctest -- run --runner go testing/synctest/tests
```

The Go SDK loads the native library `libturso_sync_sdk_kit` (`.dylib` on macOS, `.so` on
Linux, `.dll` on Windows) at run time with purego, so the build needs no CGO. The driver
loads the library of the local build, not the library embedded in the Go module. It looks
in `DYLD_LIBRARY_PATH` (macOS), `LD_LIBRARY_PATH` (Linux) or `PATH` (Windows), then in
`target/debug` next to its binary. Rebuild `turso_sync_sdk_kit` after a change to the
sync engine; the Go binary does not change.

The driver uses Go 1.24 or newer. The Go SDK has no busy gate, so the driver ignores
`ungated`. The Go SDK cannot close a database, so `reopen` closes the connections and
opens a new database handle.
