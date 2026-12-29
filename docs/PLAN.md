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

9. **MQTT 5 and 3.1.1.** `mqtt/`: codec, `session.blood` (pure bookkeeping of ids, windows and repetitions) and a client around it. The property tests let two sessions talk over a wire that breaks anywhere, with a broker that remembers or forgets, and that passes messages on early or late. Checked by hand against Mosquitto 2.0.18: both versions, plain and TLS, cut connections, and restarts of the broker.

10. **AMQP 0-9-1.** `amqp/`: codec checked against the bytes of Pika, `session.blood` (pure bookkeeping of channels, confirms, requests, consumers and what to set up again) and a client around it. The property tests run the session against a model of a broker (`broker_tests.blood`) over a wire that breaks anywhere; the same model sits behind the simulated socket. Checked by hand against RabbitMQ 3.12.1: plain and TLS, cut connections, `kill -9` of the broker, connections closed by the administrator, full queues, wrong logins, and Pika on the other end. Not covered by a test: that bytes left over from a lost connection aren't sent on the next (`s.wire.clear()`).

11. **Kafka.** `kafka/`: codec and record batches checked against the bytes of Kafka's Java classes, `outbox.blood` (pure: batches, sequence numbers, what to send again), `intake.blood` (pure: positions, partitions that come and go, commits) and a client around them. One request at a time per connection; each broker gets one for sending and one for fetching, one task looks after the cluster and one after the group. The property tests run the outbox against model brokers that lose answers, move partitions and forget producers, and the intake against logs with gaps and aborted transactions. Checked by hand against three nodes of Kafka 4.3.2: plain, TLS, all logins, `kill -9` of each node under load, cut connections, members of a group that join, freeze and die, transactions made by librdkafka, and librdkafka reading what we wrote. Not covered by a test: the last commit on `close`, except by the self-check.

12. **Azure IoT Hub.** `iothub/`: a thin layer over the MQTT client. `account.blood` and `topic.blood` (pure) are checked against the output of Microsoft's `azure-iot-device` 2.14.0, `twin.blood` (pure) keeps changes in order around the whole document, and `device.blood` is the client. The simulated hub hangs up on whatever the documentation forbids. Checked by hand against a second stand-in in Python, over TLS 1.3 with an RSA chain: Microsoft's own client works with it unchanged, and ours kept 12,000 messages through 90 cut connections and tokens of three seconds. **Not checked: a real hub.** Not covered by a test: that waiting requests end early when the connection breaks, and changes that overtake the request after a reconnect (`era`), which only the stand-in showed.

13. **SignalR.** `signalr/`: `address.blood`, `http.blood`, `websocket.blood` and `hub.blood` are pure, and checked against the examples of RFC 6455 and of the specification in `dotnet/aspnetcore`. `connection.blood` negotiates and shakes hands, `client.blood` is the client. `examples/signalr-server` is a real server in C# for the self-check. Checked by hand against ASP.NET Core 10.0: plain and TLS, cut connections (58 in 15 seconds), and `kill -9` of the server, all under load and without a wrong answer. **Not checked: Azure SignalR Service.**

14. **JetStream.** In `nats/`: `jetstream_codec.blood` (pure: settings, answers, where a delivery stands) is checked against what a real server says, `pull.blood` (pure) counts what a flow still expects, `jetstream.blood` manages and publishes, `flow.blood` reads. The simulated server has a small stream that outlives connections, and loses answers on cue. Checked by hand against nats-server 2.10.22 and 2.15.4: 38 cut connections in ten seconds, and `kill -9` of the server three times, all under load. Nothing confirmed was missing, nothing was stored twice, nothing stayed unread. **Not checked: a cluster**, so moving leaders only happen in the simulation.

15. **Key-value store.** In `nats/`: `bucket_codec.blood` (pure) says how a bucket looks as a stream, after ADR-8 of `nats-io/nats-architecture-and-design`; `bucket.blood` reads and writes; `watch.blood` follows changes with a consumer that needs no acknowledgements, and makes a new one at any gap. Checked by hand against nats-server 2.10.22 and 2.15.4: the Go client reads our buckets and we read its, and three tasks counted with one key through cut connections and `kill -9` of the server, with nothing lost or counted twice. **Not checked: a cluster.**

## Next

- JetStream and the key-value store on a cluster of three servers, with leaders that die.
- Try `iothub` on a real hub: `just iothub-selfcheck` is made for that.
