# @danthegoodman/sqlive-protocol

Shared TypeScript contracts and wire definitions. `Operation<Args, Result>`
describes a public operation. The `queries` and `mutations` maps of an `Api`
contain these types. See [the contract example](https://github.com/danthegoodman1/sqlive/tree/main/packages/test/browser).

| Operation | Transport | JSON request |
| --- | --- | --- |
| Read | POST `/_sqlive/query` | `{"name":"recent","args":{"room":7}}` |
| Write | POST `/_sqlive/mutate` | `{"name":"post","args":{"room":7,"body":"Hi"}}` |
| Subscribe | WebSocket `/_sqlive/subscribe` | `{"type":"subscribe","id":1,"name":"recent","args":{"room":7}}` |
| Unsubscribe | Same socket | `{"type":"unsubscribe","id":1}` |

HTTP uses `application/json`. Success carries `{"version":12,"data":...}`.
Failures carry `{"error":{"code":"invalid_args","message":"Invalid arguments"}}`.
A WebSocket response adds the numeric subscription `id` to either envelope.
A subscribe command replaces any previous subscription with that ID. It sends
an initial snapshot and subsequent changed results. An operation error ends
that subscription. Unsubscribe is idempotent. On reconnect, send the active
subscribe commands again to receive fresh snapshots.

The version identifies the database snapshot or committed write. Clients
never supply SQL, dependency metadata or version cursors.
