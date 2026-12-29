# Plan

Protocol reference: <https://docs.nats.io/reference/reference-protocols/nats-protocol>. Its source is `reference/nats-protocol/nats-protocol/README.md` in `nats-io/nats.docs`.

## Done

1. **Codec.** Every operation both ways, with a test-only server codec to round-trip against.
2. **Connection.** `INFO`, `CONNECT`, a PING to confirm it, credentials, `max_payload`.
3. **Publish and subscribe.** Queue groups, headers, ending after a count, slow readers, back-pressure.
4. **Request/reply.** One inbox subscription for all requests, an unguessable inbox per connection, `.NoResponders` from a 503 status.
5. **Resilience.** `run` is a loop over sessions, one per connection: `came_up` subscribes again, `went_down` clears what belonged to the old one. Back-off, server list and heartbeat are pure and live in core. `flush`, `drain`, lame duck and keep-alive share one ping counter.
6. **Simulation.** Grew along with 2 to 5 (`just sim`). The fake server misbehaves on cue: see `QUIT`, `HUSH` and `DUCK`.
7. **Model.** `nats/link.blood` holds the client's bookkeeping, pure, and `link_model_tests.blood` runs that same code through every order of events on a small network: flushes and drains tell the truth, a move loses nothing, nobody waits for ever. Not modelled: locks, the bell that wakes the writer, sockets.
8. **TLS.** `tls/` is a layer over any `Transport`: `upgrade_tls` runs the handshake and keeps the session by descriptor, `read` and `write` translate. Its lock is free during socket calls, so one task can read while another writes. Learned addresses keep the certificate name of the server that announced them (`Endpoint.tls_name`).

## Next

MQTT 3.1.1 and 5.
