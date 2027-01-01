# vircolac

Message-broker clients for the Blood language, and a SignalR client: one repository, one package per protocol. `core` holds shared plumbing, `nats` the NATS client, `mqtt` the MQTT client, `amqp` the AMQP 0-9-1 client, `kafka` the Kafka client, `iothub` a device client for Azure IoT Hub on top of `mqtt`, `signalr` a client for ASP.NET Core SignalR, `tls` a TLS layer for any transport.

## Ground rules for Blood

- Blood is pre-alpha and changes every release. Don't write it from memory. The pin is in `workspace.blood`; the docs that match it are in `~/.blood/toolchains/v0.0.30/share/skill/` (`SKILL.md`, `references/`).
- Look up every signature first: `blood map --sig 'std.sys.*'`, `blood show --docs SYMBOL`, or grep `std.sig` and `pkg.sig`. Never read those two files whole.
- After each batch of edits run `blood test` and fix the first diagnostic first. Finish with `blood check --all-errors && blood test && blood lint`.
- Nothing is done until it compiles and its tests pass. Report from the summary line (`passed=`, `failed=`, `refused=`).
- CI (`.github/workflows/ci.yml`) does the same on every push, and runs the self-checks against a real NATS server, Mosquitto, RabbitMQ, Kafka and the .NET server in `examples/signalr-server`. It pins Blood by version and checksum: change both together with `workspace.blood`.

## Design rules

- **Pure codec in the middle.** No `needs`. Untrusted input fails and never traps: check lengths before indexing. Encoders check their arguments, so a subject can't smuggle in a second command.
- **I/O behind services.** Libraries declare `needs` and never provide a host layer. Only `examples` may.
- **No generic broker API.** Share plumbing, keep each protocol's API native. The protocols each have their own `Message`: their fields differ.
- **Core may grow, but not break `nats`.** Add to it only what a second protocol will need too.
- **Refinement types** for ranges the protocol fixes. A limit the server announces at run time, such as `max_payload`, needs a run-time check.
- **Long-lived work is a loop**, run by a task inside a `scope`. Stored closures can't capture.
- **TLS is an upgrade of an open connection.** NATS sends `INFO` in plain text first. TLS has its own package, because it needs `.Fs`: `core` and the clients must never depend on it. Certificate checks can't be switched off.

## Traps found so far

- A workspace member depends on another by name only: `Dep { name: "vircolac", caps: [...] }`. A `.Path` source works locally and is refused once the package is fetched.
- `std.sim.NetEnv` has its own clock, which `with_timeout` and `std.tasks.sleep` don't move. In tests provide `std.tasks.SimClock` with `std.sim.SimNet` instead.
- Reading a quiet simulated socket fails with `WouldBlock` at once; it doesn't wait. Every read loop has to handle `Read.Idle`.
- `std.sys.Host` has no task runner. Programs also provide `std.tasks.PoolTasks`.
- A closure passed to a function that `needs { std.tasks.Tasks }` counts as parallel code and can't change its captures. That's why the client has `open`, `run` and `close` instead of a `with_client` callback. `@inline` on the function lifts this, which is enough for test helpers.
- A `linear struct` can't be shared with a `fork`, even when all its fields can. Leave `linear` off and let its linear fields enforce the clean-up.
- `Channel.recv` fails at once in a cancelled scope while the channel is still open. A loop that waits on one must stop on failure, or it spins.
- `Task.cancel` ends every task of the scope, not only that one. Since 0.0.26 this also cuts off a request that a sibling has under way, so join whoever still has something to say before you cancel the others (`run` in `kafka/client.blood`).
- The VM stops a test after 64 MiB of allocations, and idle polling uses them up. Keep simulated waits under a second.
- A closure as the last expression of a `loop` in a function that returns a value is refused as a type mismatch. Bind it: `let _ = m.with { .. }`.
- When `with_timeout` runs out, a wait on a channel inside it fails with `.Closed` like one that is over, and the timeout itself isn't always raised. Decide by `c.stopped()`, not by `.Closed`.
- A channel closes when its last `Sink` is released. If sinks come and go, keep one of your own (`keeper` in `nats/jetstream.blood`).
- JetStream doesn't answer pulls for a consumer that it doesn't know: silence. Ask for the consumer's info to find out.
- "Wrong last sequence" after a repetition doesn't prove that the first copy wasn't stored: a server forgets the ids of messages that were replaced when it restarts. `settle_stored` in `nats/jetstream.blood` says `.Conn(.Closed)` then.
- In a cluster a request can get lost while our own connection stays up, because the server behind it died. Never take "no reconnect" for "it arrived", and never count silence in a variable that starts anew with each call: callers may poll with short limits.
- nats-server 2.10 loses confirmed writes of a cluster when leaders are killed. Check clusters on a newer one before you look for the fault here, and ask each copy with `DIRECT.GET` to see whether they differ.
- An election in NATS takes 4 to 9 seconds, so a limit of 10 in a cluster check still gives some timeouts.
- A server doesn't always tell a pull that its stream was deleted (seen on 2.10.22 and 2.15.4). Then only the missing heartbeats show it.
- A consumer with one copy lives on one server. Once that is dead, the cluster never answers a `CONSUMER.CREATE` with the same name (seen on 2.15.4). Take a new name for each attempt.
- During an election `STREAM.MSG.GET` isn't answered for about 6 seconds, while `DIRECT.GET` is, but perhaps with old data. Ask again at a steady pace: pauses that double fall into the next election.
- A purge in the middle of a download shows only with the next heartbeat.
- In a cluster check, wait after each kill until all copies have caught up (`healthz` and some seconds), or the stream has no quorum and nobody could answer.
- A block passed to an `@inline` function can't contain another such block. Put the inner one in a function.
- `dbg` prints nothing in a built program.
- `std.test.assert_eq_str` takes a label first, then the two texts.
- A filter with wildcards must not go into the subject of `CONSUMER.CREATE`; the body is enough.
- Core NATS ignores a second `SUB` with a known number, checked on 2.10.22. Subscribing again relies on it.
- A test ends after 30 seconds, and TLS on the VM manages only some kilobytes per second. On a slow machine that was too little for 72 KB there and back.
- One simulated TLS handshake takes much of a test's 64 MiB. Do one or two per test. A test that ends with "byte cap spent" may also be waiting for a fake server that never started.
- `tls.cert_leaf_p256` refuses wildcard names.
- Every dependency of core that needs a capability costs each user a `Grant` line. Recheck the README's install steps from an outside project after adding one. Since 0.0.27 a `Grant` needs a `source`, which 0.0.26 refuses.
- `mut` methods on a `priv struct` can't be called from other files of the namespace. Leave `priv` off and say in a comment that it is internal.
- `verify` liveness doesn't assume that the environment may stop: without an always-enabled `Idle` action, an unused budget counts as something that must still happen, and stuck states pass.
- Change `link.blood` and its model together, then plant a mistake and see the model catch it.
- Mosquitto passes a message of `ExactlyOnce` on only when it is released, so a PUBREC doesn't mean that it is safe. Never finish such a message before its PUBCOMP.
- Mosquitto 2.0.18 stalls when many messages of `ExactlyOnce` wait beyond its window of 20. Paho sees the same, so keep fewer on the way in self-checks. It also drops messages for a client once too many wait.
- In MQTT a message of `AtMostOnce` can be overtaken by others. Tests that rely on the order need a pause.
- RabbitMQ closes a channel for any mistake on it, and says nothing about which message it was. `amqp/session.blood` sends the suspects one at a time to find out.
- After a break, RabbitMQ may still believe in the old connection: exclusive queues and consumers then answer 405 or 403. That isn't a refusal to give up on.
- Commands that make the fake AMQP broker misbehave are messages, and the client repeats unconfirmed ones. Each cue works once.
- A closure given to a test's `with_client` can't contain a `scope` that forks. Put that in a function.
- `Task.join` doesn't fail, it returns a `Result`: `is .Ok(3)`.
- Check that a test which kills a broker really did: the client's `reconnects()` has to go up.
- In Kafka, "not the leader" from a new broker doesn't mean that the old one didn't store the batch. `Outbox` keeps the doubt (`Sending.doubtful`) until a broker settles it; without that, a new producer id doubles messages.
- A partition can go away and come back within one Kafka transaction. Its messages then come again, so `Txn.mark` compares tickets, or the transaction would do them twice.
- A Kafka client that reads and writes keeps up to seven connections to one broker. The fake one needs a server task for each.
- A task that changes the state with `pass_on` rings its own bell. `keep_transactions` takes that ring back, or it spins. Only tests on the VM showed it (`step_budget_exceeded`).
- The same trap, found later: `learn` rang `look` through `pass_on`, so 100 answers that were meant to take ten seconds took less than one. Only `Outbox.urgent` rings now. Count time, not answers.
- "It worked" isn't enough to start delays over: a server can be of use for a moment and throw us out each time. `Backoff.ended` also asks whether the connection lasted. A new loop that asks a server for something needs a pause for when the answer comes at once and is of no use, and that pause has to count towards the caller's limit.
- The fake servers of the tests keep state over connections. What is meant for the new one must not go to a task that still serves the old one. Tests that count on noticing a break within some milliseconds fail when a task more or less takes part: leave room.
- A Kafka broker can hear of a new topic half a second after the others (seen on 4.0.0). Test on a cluster where several clients create topics at once.
- A proxy that cuts connections after a number of bytes stops Kafka for good once a single answer is larger than that. Cut by time. A backlog is enough for that, so a storm that ends in silence behind such a proxy proves nothing.
- In Kafka, a loop that goes round again because "the group sorts it out" (thrown out, stale offsets, offset out of range) needs a pause too, and `publish` rings `look` for as long as the client has no name. Count requests per kind with `sour` and `rude` of the fake broker.
- What a client asks anew after each reconnect must not be a message that MQTT repeats as well, or there is one more with every connection. IoT Hub takes questions about the twin with `AtMostOnce`: Microsoft's example sends them so.
- An answer about metadata only covers the topics that were asked for. What comes up meanwhile has to stay marked as stale.
- `with_timeout` counts as parallel code: nothing outside may be changed in it, and what it uses can't be `linear`.
- `std.sync.WaitFlag.wait_timeout` doesn't let other tasks run on the VM, so simulated tests can't see what a client does while `close` waits. To see values from a test on the VM, use `std.test.assert_eq_str`; `dbg` is refused there.
- IoT Hub's classic address only speaks TLS 1.2 and Blood only 1.3, so devices need `HUB.device.azure-devices.net`. Blood's handshake offers P-384 only if `ClientConfig.groups` names it (new in 0.0.27), and we don't.
- IoT Hub hangs up on what it doesn't like, and the MQTT client would send that again for ever. Refuse it before sending.
- Microsoft's documentation is in the public repository `MicrosoftDocs/azure-docs`, under `articles/iot-hub`, when learn.microsoft.com is out of reach.
- `Transport.read` can come back with nothing. That isn't a sign of life from the other side.
- ASP.NET Core gives "Connection closed with an error." for every mistake of a client. To see what it does, send raw messages with Node's `WebSocket`.
- .NET's MessagePack is silent about two mistakes: names in the wrong case are ignored, and a text for a `byte[]` gives the bytes of its letters. A date as text is refused.
- ASP.NET Core reads nothing more from a client whose stream a hub method is too slow for. Other calls on that connection wait, but its own pings go on, so neither side hangs up.
- If a hub method ends while an 11th unread item of its stream waits, ASP.NET Core 10 drops the connection (`ChannelClosedException` in its log). A self-check mustn't send more than 10 items to a method that stops reading.
- ASP.NET Core 10 doesn't count a stream item whose stream has ended or whose type is wrong (`StreamBindingFailureMessage`), so after one the numbers for resuming are off and calls get lost or run twice. Only a confirmation of all that went out proves that both sides agree.
- When resuming, ASP.NET Core puts the start of a message that was cut off in front of what comes next, if its WebSocket frame was larger than its buffer (4 KiB). Hence one frame per message, and `LARGE` in `signalr/ledger.blood`.
- ASP.NET Core answers 409 while it is still busy with the last attempt to resume. Try again.
- With `AllowStatefulReconnects`, sending to a group waits for members whose connection is broken. Load tests need a group per client.
- To test resuming, cut connections after a time, not after a number of bytes: the server confirms once a second, and what is unconfirmed has to fit through one connection.
- When a client leaves, ASP.NET Core drops the calls it hasn't started, over every way and with or without a goodbye. A check that counts calls has to end with an `invoke`.
- In a request pipeline before `MapHub`, `context.WebSockets.IsWebSocketRequest` is false. Look at the header `Upgrade`.
- Over long polling the hub sends no pings, and an answer to a `POST` waits while the hub is too busy to read. So `State.posting` stops the count of silent spells, and `State.quiet` watches the other direction.
- `std.json.Value` holds its lists in a `buf`, not a `Vec`: build them with `std.buf.new()` and read them with `get`.
- .NET 10 refuses a `CancellationToken` in hub methods that don't stream: the call just fails.
- In byte strings (`b"..."`) a `$` stands for itself; in text it is `$$`.
- Don't run two `blood build`s of this workspace at the same time, nor `lint` beside `check`: one is refused as superseded.
- Only whoever has claimed a WebSocket (`Web.busy`) may send on it: a pong in the middle of a frame breaks the connection. Never mask while holding the lock: a slow reader gets cut off by the server.
- A layer that gets a write of `0` from below has to keep what it framed or sealed already, and must not frame it again (`owed` in `core/web_transport.blood` and `tls/transport.blood`).
- In `INFO`, `tls_required` is about the plain port, also when it comes over a WebSocket.

## Where things stand

`docs/PLAN.md` has the remaining milestones. Commit per milestone.
