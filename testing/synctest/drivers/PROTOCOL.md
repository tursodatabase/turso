# Driver protocol

`synctest run --runner js|go` runs the client steps through a driver process: a small
program that uses the sync API of one SDK. The runner keeps the server steps (`server
exec`) and the checks. The default runner, `rust`, drives `sync/sdk-kit` in process.

## Process

- The runner starts one driver process for each client, at `init`. The process ends when
  the runner closes its stdin, at the end of the test.
- Commands: `node testing/synctest/drivers/js/driver.mjs` for `js`, the binary
  `target/synctest-go-driver` (built from `testing/synctest/drivers/go`) for `go`.
  `--driver CMD` replaces the command.
- The runner writes one JSON object per line to stdin. The driver writes one JSON object
  per line to stdout. Each request has an `id`; the response has the same `id`. Responses
  can come in any order (see tasks). The driver writes logs only to stderr.

## Requests

| Request | Meaning |
|---------|---------|
| `{"id":1,"cmd":"open","path":P,"url":U,"client_name":N,"ungated":B}` | Create the local database at path `P` (a file path) and bootstrap it from the server at `U`. `ungated` is informational: an SDK without a busy gate ignores it. |
| `{"id":2,"cmd":"exec","conn":C,"stmts":[S1,S2]}` | Run the statements in order on connection `C`. The driver opens `C` at its first use. `main` is the default connection. On an error, stop and return the error; statements that already ran stay. |
| `{"id":3,"cmd":"pull"}` | Pull. Result: one row `[true]` if changes were applied, else `[false]`. |
| `{"id":4,"cmd":"push"}` | Push. No rows. |
| `{"id":5,"cmd":"sync"}` | Push, then pull. The result of the pull. |
| `{"id":6,"cmd":"checkpoint"}` | Sync checkpoint. No rows. |
| `{"id":7,"cmd":"reopen"}` | Close all connections and the database, then open it again from the same path with the same options. |
| `{"id":8,"cmd":"close","conn":C}` | Close connection `C`. An open transaction on it is rolled back. |
| `{"id":9,"cmd":"spawn","task":T,"op":{...}}` | Start the request `op` (any request above except `open`, `spawn` and `wait`) in the background as task `T`, and respond `{"id":9,"ok":true}` at once. |
| `{"id":10,"cmd":"wait","task":T}` | Wait for task `T` to end. The response is the response of its `op`. |

## Responses

- Success: `{"id":N,"ok":true,"rows":[[V,...],...]}`. `rows` is the concatenation of the rows
  of all statements. Omit `rows` or give `[]` when there are none.
- Failure: `{"id":N,"ok":false,"error":"message"}`. The message is the SDK's error message.
- A value `V` is one of: `null`, `{"i":"42"}` (integer as a decimal string),
  `{"f":1.5}` (real), `{"t":"text"}`, `{"b":"<base64>"}` (blob), `true`/`false` (pull result).

The runner formats the values as the `rust` runner does.
