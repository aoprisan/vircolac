# Plan

Protocol reference: <https://docs.nats.io/reference/reference-protocols/nats-protocol>. Its source is `reference/nats-protocol/nats-protocol/README.md` in `nats-io/nats.docs`.

## Done

1. **Codec.** Every operation both ways, with a test-only server codec to round-trip against.
2. **Connection.** `INFO`, `CONNECT`, a PING to confirm it, credentials, `max_payload`.
3. **Publish and subscribe.** Queue groups, headers, ending after a count, slow readers, back-pressure.
4. **Request/reply.** One inbox subscription for all requests, an unguessable inbox per connection, `.NoResponders` from a 503 status.

## Next

5. **Resilience.** Reconnect with backoff from `schedule`, rotating through the configured servers and `Info.connect_urls`. Move away when `Info.lame_duck` is set. Resubscribe, the request inbox included (`Registry.inbox_sid`). `flush` as a PING round trip, `drain`, and our own pings with a missed-pong limit. `Reconnect` and `KeepAlive` go in core.
6. **Simulation.** The fake server and most scenarios exist (`just sim`). Missing: missed pongs, reconnecting and resubscribing.
7. **Model.** Disconnected, Connecting, Connected, Reconnecting, Draining and Closed in `verify.spec`.

Then a TLS transport as its own package, so that only its users grant `.Fs`. `Transport.upgrade_tls` is its hook.
