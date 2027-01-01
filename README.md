# vircolac

Message-broker clients for the [Blood](https://blood-lang.org) language, and one for ASP.NET Core SignalR: one repository, one package per protocol.

| Package | What it is | State |
|---|---|---|
| `vircolac` (`core/`) | Endpoints, the byte transport, framing, back-off, heartbeats | In use by every client |
| `vircolac.nats` (`nats/`) | NATS client | Connect, publish, subscribe, request/reply, reconnect, JetStream, key-value store, object store, services, logins with a key, WebSockets |
| `vircolac.mqtt` (`mqtt/`) | MQTT 5 and 3.1.1 client | Every quality of service, retained messages, wills, kept sessions, reconnect, WebSockets |
| `vircolac.amqp` (`amqp/`) | AMQP 0-9-1 client, for RabbitMQ | Exchanges, queues, confirmed publishing, consumers, reconnect |
| `vircolac.kafka` (`kafka/`) | Kafka client, for 4.0 or later | Producing without doubles, transactions, consumer groups, compression, SASL, reconnect |
| `vircolac.iothub` (`iothub/`) | Device client for Azure IoT Hub, on top of `vircolac.mqtt` | Messages both ways, direct methods, device twin, reconnect. **Never tried on a real hub** |
| `vircolac.signalr` (`signalr/`) | Client for ASP.NET Core SignalR | Calls both ways, streams both ways, JSON and MessagePack, tokens, redirects, reconnect, resuming a connection, WebSockets, server-sent events and long polling |
| `vircolac.tls` (`tls/`) | TLS 1.3 for any of the clients | In use by all |
| `vircolac.examples` (`examples/`) | Programs to run by hand | |

The packages share plumbing, not an interface: each client keeps its protocol's own API.

Blood is pre-alpha and so is this. It is pinned to Blood 0.0.30.

> **Not for production.** TLS here is Blood's own TLS and cryptography, which are unaudited.

## NATS quick start

```blood
namespace app

priv fn run() needs { vircolac.Transport, std.tasks.Tasks, std.sys.Random, std.sys.Stdio } fails { vircolac.nats.Error } {
    let client = vircolac.nats.Client.open("nats://localhost:4222", vircolac.nats.Options {})?
    defer vircolac.nats.Client.release(move client)
    scope {
        let io = fork { client.run() }
        defer client.close(move io)

        let greetings = client.subscribe("greet.*", vircolac.nats.SubscribeOptions {})?
        defer client.unsubscribe(move greetings)
        client.publish("greet.joe", b"hello")?
        if greetings.next() is .Some(m) {
            std.sys.Stdio.eprintln("${m.subject}: ${std.text.from_utf8_lossy(m.payload)}")
        }
    }
}

pub fn main() -> u8 {
    provide { std.sys.Host, std.tasks.PoolTasks, vircolac.Transport.Tcp } {
        try {
            run()?
            0
        } catch {
            e => {
                std.sys.Stdio.eprintln("nats: $e")
                1
            }
        }
    }
}
```

`client.run()` moves the bytes, so fork it once and close the client before its `scope` ends. After that, any number of tasks can use the client.

- `publish` queues a message and waits only when `Options.max_pending` bytes are queued already. Success means it was queued, not that the server has it: `client.flush(limit)` waits until it does.
- `next` answers `.None` when the subscription has ended or the client has stopped for good; `client.stopped()` says why.
- For an orderly end: `drain`, wait for the tasks that read, `flush`, then `close`. `close` alone sends what is queued, but doesn't confirm it.
- A subscription holds `SubscribeOptions.capacity` messages. If its reader falls further behind, new ones are dropped and counted in `client.dropped(sub)`.
- `client.request(subject, payload, limit)` waits for one reply. It fails with `.NoResponders` at once when nobody is listening, and with `.Conn(.Timeout)` after `limit`. `client.respond(request, payload)` answers one.
- To read a subscription in another task, subscribe first and `fork` in a `scope` inside, so that the subscription outlives the task.
- Credentials go in the URL (`nats://user:password@host`, `nats://token@host`) or in `Options.auth`.

### Services

A service answers requests, and tools such as `nats micro` can find it and see how it is doing:

```blood
let math = client.add_service(vircolac.nats.ServiceConfig { name: "math", version: "1.0.0" })?
defer client.end_service(move math)
let double = math.endpoint(client, vircolac.nats.EndpointConfig { name: "double", subject: "math.double" })?
defer client.end_endpoint(math, move double)
scope {
    let desk = fork { math.run(client) }
    defer std.tasks.Task.cancel(move desk)
    while double.next() is .Some(r) {
        if r.message.payload.is_empty() { math.refuse(client, r, 400, "nothing to double")? } else { math.respond(client, r, twice(r.message.payload))? }
    }
}
```

- `run` answers those who look for the service. Fork it once.
- Start as many instances as you like: each request goes to one of them. `Share.Everyone` sends it to all.
- Several tasks can read one endpoint and work side by side. Give each endpoint a task of its own.
- `respond`, `refuse` or `finish` ends a request and counts it. `stats` has the numbers.
- To stop, call `math.stop(client, limit)` from another task: `next` still brings what has arrived, then `.None`.
- On the other side, `m.service_error()` tells whether an answer is an error, and `client.services("", wait)` finds what is running.

### Logging in with a key

Servers with accounts of their own, such as Synadia Cloud, give each user a `.creds` file. It holds a JWT, which says who you are, and a key to prove it. Your program reads the file, the client only takes the text:

```blood
let text = std.sys.Fs.read_text("user.creds")?
let auth = vircolac.nats.Auth.from_creds(text)?
let client = vircolac.nats.Client.open("tls://connect.ngs.global", vircolac.nats.Options { auth })?
```

- If the server lists public keys instead, use `.Nkey(vircolac.nats.Nkey.parse(seed)?)`. The seed begins with `SU`, and `public()` gives what the server has to list.
- The client signs a number that the server picks for each connection. The key itself is never sent, and it can't be printed. It does stay in memory, and isn't wiped.
- When a JWT expires, the server closes the connection. Call `client.login(auth)` with a new one before that, and the client comes back with it. Otherwise it tries until `Options.reconnect` gives up, and `stopped()` says `Authorization Violation`.
- Use `tls://`. Without TLS, somebody in between can pass the server's number on to you and use your answer to log in.

### When a server goes away

The client connects to the next server and subscribes again, with random, growing delays (`Options.reconnect`). It takes turns between the URLs you gave, separated by commas, and the servers the cluster announces (`Options.discover`). It gives up after 60 failures in a row and then stops; `attempts: 0` stops at once.

- Publishes made meanwhile are queued, up to `max_pending`.
- **Messages on their way when a connection breaks are lost**, in both directions, as in every core NATS client. `client.reconnects()` changes when that may have happened, and a `flush` fails if the connection breaks while it waits.
- A server that announces its shutdown is left in good order: the client first makes sure that it has everything, and that nothing it sent is still on the way. Messages that others publish during the move itself can be missed.
- A server that stops answering is given up after about six minutes. `Options.keep_alive` makes that shorter.
- `client.status()` tells whether it is connected, reconnecting or stopped, and why.

### JetStream

Core NATS forgets a message once it is delivered. JetStream keeps it in a stream, and sends it again until somebody acknowledges it. The server needs `nats-server -js`. JetStream uses the same client, inside the same `scope`:

```blood
let js = vircolac.nats.JetStream {}
js.create_stream(client, vircolac.nats.StreamConfig { name: "ORDERS", subjects: ["orders.*"] })?
js.publish(client, "orders.new", b"one coffee")?

js.create_consumer(client, "ORDERS", vircolac.nats.ConsumerConfig { name: "kitchen" })?
let orders = js.flow(client, "ORDERS", "kitchen", vircolac.nats.FlowOptions {})?
defer client.end_flow(move orders)
while orders.next(client)? is .Some(order) {
    std.sys.Stdio.eprintln(std.text.from_utf8_lossy(order.message.payload))
    order.ack(client)?
}
```

- `publish` waits until the server has stored the message. If the connection breaks meanwhile, the client sends it again with the same id, and the stream keeps only one of them. `publish_all` does that for many at once and says what became of each.
- **A failed publish may still have been stored**, unless the error comes from the server or from the client's own checks. If your program tries again itself, set `NewMessage.id`, so that the stream recognizes the message. It remembers ids for `StreamConfig.duplicate_window`, which is two minutes if not set.
- `expect_last` and `expect_last_on_subject` store a message only if nobody else was faster.
- A `flow` goes on after a reconnect, and several tasks or programs can share the work of one consumer. `fetch` takes a few messages at a time instead.
- **Messages can come more than once**: when an acknowledgement is lost, or takes longer than the consumer's `ack_wait`. `ack_confirmed` waits until the server has it. `retry` gives a message back, `working` asks for more time, and `reject` means never again.
- Streams and consumers are created, changed, listed and deleted with the same `js`. Settings without a field of their own are in `other`, under the server's names, and survive a change.
- Only consumers that are asked for messages (pull) are supported, not those that push.
- **In a cluster**, set `replicas: 3`, and `JetStream { limit: std.time.seconds(15) }` or more. When a server dies, NATS can need ten seconds to choose a new leader, and calls fail until then, with `.Conn(.Timeout)` or `.Api` and code 503. Flows and watches go on by themselves.
- **Don't run a cluster on NATS 2.10 if you can't afford to lose data.** When we killed servers of version 2.10.22 and 2.10.29 under load, a stream with three copies at times went back to an older state and lost writes it had confirmed, and its copies then differed. We didn't see that with 2.15.4.
- If somebody else was faster (`Error.is_conflict`), nothing was stored. If the connection broke meanwhile and that can't be told for sure, the error is `.Conn(.Closed)` instead.

### Key-value store

It keeps values by key, on top of JetStream, in buckets that other NATS clients can use too:

```blood
let js = vircolac.nats.JetStream {}
let settings = js.create_bucket(client, vircolac.nats.BucketConfig { name: "settings", history: 5 })?
let first = settings.put(client, "lamp.color", b"red")?
settings.update(client, "lamp.color", b"blue", first)?

let changes = settings.watch(client, "lamp.*", vircolac.nats.WatchOptions {})?
defer client.end_watch(move changes)
while changes.next(client)? is .Some(change) {
    match change {
        .Entry(e) => std.sys.Stdio.eprintln("${e.key} is ${std.text.from_utf8_lossy(e.value)}"),
        .Ready => std.sys.Stdio.eprintln("that was all so far"),
    }
}
```

- Every change gets a revision. `update` and `delete_revision` only work if the key still has the revision you give, and `create` only if it has no value. Otherwise they fail with an error that `Error.is_conflict` knows: read the key again and decide anew.
- **After a `.Conn` a change may be stored or not.** For a counter, that means it may have counted.
- `get` brings the latest value, `get_revision` and `history` older ones as far as `BucketConfig.history` keeps them, and `keys` the keys that match a filter.
- A `watch` begins with the latest values, the whole history, or only what changes from now on. It goes on after a break without missing the latest value of a key.
- `delete` leaves a mark, so that watches hear of it, and `purge` removes the history as well. `sweep` cleans up old marks.
- Reads go to the server that takes the writes. Many other clients read from any server of a cluster, which is faster but can bring an old value.
- Not supported: a lifetime for single keys, mirrors, and limits for the marks that the server leaves when values expire. A bucket that has them can be read.

### Object store

For files and other things that are too large for one message. A store cuts them into pieces, and other NATS clients can read it and write to it.

```blood
let files = js.create_store(client, vircolac.nats.StoreConfig { name: "files" })?
let info = files.put(client, "reports/may.pdf", bytes)?
if files.get(client, "reports/may.pdf")? is .Some(data) { use(data) }
```

What doesn't fit into memory goes piece by piece:

```blood
let up = files.upload(client, vircolac.nats.ObjectMeta { name: "video", description: "Take 3" })?
up.write(client, some_bytes)?        // as often as you like
let info = up.finish(client)?        // only now can others see it

let .Some(down) = files.download(client, "video")? else { return }
defer client.end_download(move down)
while down.next(client)? is .Some(piece) { use(piece) }
```

- An object is replaced all at once: until `finish`, others read the old one.
- Size and SHA-256 are checked at the end. Trust what `Download.next` brought only when it has returned `.None`; `get` does this for you.
- `.Damaged` from a download can also mean that somebody replaced the object meanwhile. `get` then reads the new one.
- If you give up an upload yourself, call `cancel`. If your program dies in the middle, or the server is killed while it cleans up, pieces stay in the store: nobody sees them, but they take up room.
- `delete`, `list`, `watch`, `describe` (rename, description, headers), `link` and `seal` do what the other clients do.
- The library doesn't read or write files. Your program does that.

### NATS over WebSocket

Where only web ports are open, use a `ws://` or `wss://` URL and one more layer:

```blood
let roots = vircolac.tls.system_roots()?
provide { vircolac.Transport.Tcp, vircolac.tls.Tls(roots), vircolac.WebSockets } { .. }
```

- Everything else stays the same, coming back after a break included. Both kinds of URL can stand in one list of servers.
- For `ws://` alone, leave the TLS layer out. `ws://` is not encrypted, passwords included.
- With `wss://`, TLS comes before anything else, and the certificate is checked as below.
- The default ports are 80 and 443. A path and a query go into the request: `wss://example.org/nats?tenant=a`.
- Credentials in the URL are for NATS. They don't go into the web request.
- Not supported: compression, headers of your own, and web proxies.

The server needs a `websocket` block in its configuration. `examples/nats-web/web.conf` is one for trying it out, and all NATS examples take `ws://` URLs.

### TLS

Add the `vircolac.tls` package and put its layer on top of the plain one:

```blood
let roots = vircolac.tls.system_roots()?
provide { vircolac.Transport.Tcp, vircolac.tls.Tls(roots) } { .. }
```

`examples/secure.blood` is a whole program. For servers with a private certificate authority, use `vircolac.tls.roots_from_pem(pem)`.

- **Use `tls://` URLs.** Then the client never sends anything unencrypted, credentials included. With `nats://` it uses TLS only if the server's first, unencrypted message asks for it, and somebody on the way can change that message.
- For MQTT that is `mqtts://`, and for AMQP `amqps://`. There `mqtt://` and `amqp://` never use TLS.
- The certificate has to come from a trusted authority and carry the host name of the URL. There is no way to skip that. Servers the cluster announces by address have to carry the name of the server that announced them.
- Without the layer, `tls://`, `mqtts://` and `amqps://` URLs and servers that require TLS are refused, never downgraded.
- TLS 1.3 only. Not supported: client certificates, and servers set to `handshake_first`.

## MQTT quick start

```blood
priv fn run() needs { vircolac.Transport, std.tasks.Tasks, std.sys.Random, std.sys.Stdio } fails { vircolac.mqtt.Error } {
    let client = vircolac.mqtt.Client.open("mqtt://localhost", vircolac.mqtt.Options {})?
    defer vircolac.mqtt.Client.release(move client)
    scope {
        let io = fork { client.run() }
        defer client.close(move io)

        let limit = std.time.seconds(5)
        let _ = client.subscribe("home/+/temperature", vircolac.mqtt.SubscribeOptions { qos: .AtLeastOnce }, limit)?
        let reading = vircolac.mqtt.Message { topic: "home/attic/temperature", payload: b"21.5", qos: .AtLeastOnce }
        client.send_confirmed(reading, limit)?
        if client.next() is .Some(m) {
            std.sys.Stdio.eprintln("${m.topic}: ${std.text.from_utf8_lossy(m.payload)}")
        }
    }
}
```

`main` is the same as for NATS. The client speaks MQTT 5; for an older broker set `Options.version` to `.V311`.

- **All messages come out of one stream**, `client.next()`, whatever subscription they belong to. `vircolac.mqtt.matches(filter, topic)` tells them apart.
- Taking a message from `next` acknowledges it. If your program dies while it handles one, that message is gone.
- `publish` and `send` queue a message, and wait only when `Options.max_pending` bytes are queued or unacknowledged. `send_confirmed` waits until the broker has the message; `flush` does that for all of them at once. Neither can tell what became of messages of `AtMostOnce`.
- `close` doesn't wait for acknowledgements: `flush` first if they matter.
- A slow reader loses messages of `AtMostOnce` beyond `Options.inbox`, counted in `client.dropped()`. The broker holds the others back, and may drop them when its own queue is full.
- `next_delivery` leaves the acknowledgement to you: call `acknowledge` once the message is dealt with.
- `login` changes the credentials for the next connection, for those that expire.
- MQTT 3.1.1 has no way to refuse a message. A broker that doesn't want one drops it, and the client can't tell.
- Set `client_id` and `resume: true` to pick up where the last run of the program left off, messages that came meanwhile included. Messages the program itself hadn't got rid of are not kept.

When the broker goes away, the client connects again as described for NATS. Then:

- Messages of `AtLeastOnce` and `ExactlyOnce` without an answer are sent again. Those of `AtMostOnce` on their way are lost.
- **`ExactlyOnce` needs a broker that keeps the session.** If it comes back without, a message may arrive twice. The client prefers that to losing it.
- If another client connects with the same id, this one stops instead of pushing back.

### MQTT over WebSocket

Add the layer `vircolac.WebSockets` as described for [NATS](#nats-over-websocket), and use a `ws://` or `wss://` URL. Most brokers want a path, often `/mqtt`: `wss://broker.example.org/mqtt`. The broker has to agree to the subprotocol `mqtt`, as the standard says, or the client refuses the connection.

Not supported: topic aliases, subscription identifiers, enhanced authentication.

## AMQP quick start

This is AMQP 0-9-1, the protocol of RabbitMQ. AMQP 1.0, which Azure Service Bus and others use, is a different protocol with nearly the same name.

```blood
priv fn run() needs { vircolac.Transport, std.tasks.Tasks, std.sys.Random, std.sys.Stdio } fails { vircolac.amqp.Error } {
    let client = vircolac.amqp.Client.open("amqp://localhost", vircolac.amqp.Options {})?
    defer vircolac.amqp.Client.release(move client)
    scope {
        let io = fork { client.run() }
        defer client.close(move io)

        let limit = std.time.seconds(5)
        let _ = client.declare_queue(vircolac.amqp.Queue { name: "greetings" }, limit)?
        client.publish("", "greetings", b"hello")?
        client.flush(limit)?

        let greetings = client.consume("greetings", vircolac.amqp.ConsumeOptions {}, limit)?
        defer client.cancel(move greetings)
        if client.next(greetings) is .Some(d) {
            std.sys.Stdio.eprintln(std.text.from_utf8_lossy(d.message.body))
            let _ = client.ack(d)
        }
    }
}
```

`main` is the same as for NATS. The virtual host goes at the end of the URL (`amqp://user:password@host/vhost`) or in `Options.vhost`.

- **Every message is confirmed.** `publish` and `send` queue a message, and wait only when `Options.max_pending` bytes are queued or unconfirmed. `send_confirmed` waits until the broker has the message; `flush` does that for all of them at once, and fails if one was refused.
- Refusals: `.Refused` means that the exchange doesn't exist, `.Nacked` that a queue was full, and `.Returned` that a message with `mandatory: true` reached no queue. **Without `mandatory`, RabbitMQ drops such a message and confirms it.** `client.refused()` counts all of them.
- Settle each message from `next` with `ack`, `requeue` or `reject`. What isn't settled goes back to its queue when the program ends. `prefetch` limits how many wait for that at a time. `auto_ack: true` acknowledges on reading.
- `next` answers `.None` when the consumer has ended, for example because somebody deleted its queue; `client.ended(consumer)` says why.
- A queue without a name gets a random one from the client, and keeps it across reconnects. Use `exclusive: true` for one that goes away with the connection.
- Channels are the client's business. A mistake never disturbs anything but the call that made it.
- `close` doesn't wait for confirms: `flush` first if they matter.

When the broker goes away, the client connects again as described for NATS. Then it first declares and binds again what was set up through it, and starts its consumers again. `client.refused()` tells if something couldn't be set up.

- **Messages can arrive twice, in both directions.** What had no confirm yet is sent again, and what wasn't acknowledged is delivered again. Give messages a `message_id` if that matters.
- `ack` answers `false` for a message from before the break: it comes again.
- Only durable queues keep their messages when the broker itself restarts. Queues are durable and messages persistent unless you say otherwise.

Not supported: transactions, `basic.get`, bindings between exchanges, logins other than by user name and password.

## Kafka quick start

```blood
priv fn run() needs { vircolac.Transport, std.tasks.Tasks, std.sys.Random, std.sys.Clock, std.sys.Stdio } fails { vircolac.kafka.Error } {
    let read = vircolac.kafka.Read { topics: ["greetings"], group: .Some("readers") }
    let client = vircolac.kafka.Client.open("kafka://localhost", vircolac.kafka.Options { read: .Some(read) })?
    defer vircolac.kafka.Client.release(move client)
    scope {
        let io = fork { client.run() }
        defer client.close(move io)

        client.publish("greetings", b"hello")?
        client.flush(std.time.seconds(5))?

        if client.next() is .Some(r) {
            std.sys.Stdio.eprintln(std.text.from_utf8_lossy(r.value ?? []))
            let _ = client.commit(r)
        }
    }
}
```

`main` is the same as for NATS. `kafkas://` is Kafka over TLS, on port 9093; the scheme is ours, Kafka has none. One broker in the URL is enough, but name several in case that one is down.

Sending:

- `publish` and `send` queue a message, and wait only when `Options.max_pending` bytes are queued or unanswered. `send_confirmed` waits until all replicas in sync have the message, and says where it is. `flush` does that for all of them at once, and fails if one was refused.
- **As long as the client lives, each message arrives once and in order**, also when brokers die: they recognise what they have already. If the program itself sends again after a timeout or a restart, that is a new message to them.
- Messages with the same `key` go to the same partition, the one the Java client would choose. Without a key, partitions take turns.
- A message that a broker refuses doesn't hold up the others. `client.refused()` counts them.

Reading:

- `Read` says what to read, once and for the whole client; `next` returns messages from all partitions. Open a second client for a second group.
- **`commit` covers a message and everything before it in its partition**: that is how Kafka counts. So don't commit while an earlier message is still being handled. Commits are sent every `commit_every`, and on `close`; `flush_commits` waits for them.
- When members come and go, partitions move. `commit` answers `false` if this one belongs to somebody else by now; that member starts at the last commit, so **messages can be read twice**.
- Without a group, the client reads all partitions from `start` on, and nobody remembers how far it got.
- Messages of transactions that were taken back are left out.

Transactions:

```blood
/// Reads an order and sends an invoice: both count, or neither.
priv fn bill(client: vircolac.kafka.Client) needs { std.sys.Clock } fails { vircolac.kafka.Error } {
    let limit = std.time.seconds(20)
    let .Some(order) = client.next() else { return }
    let t = client.begin(limit)?
    defer client.end(move t)
    client.publish("invoices", order.value ?? [])?
    let _ = client.commit(order)
    client.commit_transaction(t, limit)?
}
```

- `Options.transactions` gives the client an id. It then sends and commits only between `begin` and `end`, and everything in between counts together: messages to any topics, and how far the group has read. `end` takes back what `commit_transaction` didn't commit.
- **Read, handle, send, commit: this way each message is handled exactly once**, as far as it's about Kafka. A mail you send meanwhile isn't taken back.
- After a transaction that failed, `next` goes back to the last commit and brings the same messages again. So the program just starts over.
- Each client that runs at the same time needs an id of its own. Another client that opens with the same id takes over, and the first one stops with code 47. Give a program its old id when it restarts: that ends at once what it had left open.
- **After an error of the kind `.Conn`, `commit_transaction` may still have committed.** Call it again to find out. When you read and send as above, it doesn't matter.
- Nobody can read past an open transaction, so keep them short. The brokers take back one that is open for longer than `Options.transaction_timeout`.
- A transaction costs a few round trips, about 30 ms on our test cluster of three brokers. Put many messages into one: `examples/kafka_copy.blood` shows how.
- Other readers only leave out what was taken back if they ask for committed messages: `isolation.level=read_committed` in most clients.

When a broker goes away, the client finds the new leaders by itself. While nothing works it waits longer each time, up to a second. It gives up only when no broker answers for as long as `Options.reconnect` says, or when a broker is too old. Groups use the protocol of KIP-848, which needs Kafka 4.0; on an older broker the client stops and says so. Everything else works from 3.1 on. Checked with 3.1.2, 3.9.1, 4.0.0, 4.1.1 and 4.3.2; CI uses 4.0.0 and 4.3.2.

A topic that no broker knows is refused after about ten seconds. Until then it may just be too new: brokers hear of a topic at different times.

For a login, put the user and password into the URL or the options, and choose `Options.login`: `.Plain`, `.ScramSha256` or `.ScramSha512`.

Not supported: the older group protocol, seeking, share groups, Kerberos and OAuth.

## Azure IoT Hub quick start

> **Never tried on a real hub.** It follows Microsoft's documentation, and agrees with Microsoft's own Python client about tokens and topics. It was run over TLS against a stand-in that is as strict as the documentation says a hub is.

```blood
priv fn run(connection_string: str) needs { vircolac.Transport, std.tasks.Tasks, std.sys.Random, std.sys.Clock, std.sys.Stdio } fails { vircolac.iothub.Error } {
    let account = vircolac.iothub.Account.parse(connection_string)?
    let device = vircolac.iothub.Device.open(account, vircolac.iothub.Options {})?
    defer vircolac.iothub.Device.release(move device)
    scope {
        let io = fork { device.run() }
        defer device.close(move io)

        device.send_confirmed(vircolac.iothub.Message { body: b"21.5" }, std.time.seconds(10))?
        while device.next() is .Some(event) {
            match event {
                .Message(m) => std.sys.Stdio.eprintln(std.text.from_utf8_lossy(m.body)),
                .Call(call) => device.answer(call, 200, .Null)?,
                .Twin(twin) => std.sys.Stdio.eprintln("wanted: ${twin.desired}"),
                .Change(change) => std.sys.Stdio.eprintln("changed: ${change.properties}"),
            }
        }
    }
}
```

This always runs over TLS, so `main` needs the TLS layer: `examples/iothub_device.blood` is a whole program.

- **Where port 8883 is blocked**, set `Options.web` to `true`. The client then uses a WebSocket on port 443, and `main` needs the layer `vircolac.WebSockets` on top of the one for TLS.

- **Use the connection string of the device endpoint**, `HUB.device.azure-devices.net`. The portal and `az iot hub device-identity connection-string show --hostname-type device` give it. The classic address, `HUB.azure-devices.net`, only speaks TLS 1.2, which Blood doesn't.
- The hub needs the classic connection profile, which is the usual one. The preview for MQTT 5 takes certificates only, and those aren't supported here.
- `next` brings the whole twin first, and again after every reconnect, because the hub doesn't repeat changes that were missed. In between come the changes, in order and without gaps.
- `report` changes the reported properties; `twin` looks at the whole twin again.
- Messages are sent until the hub has them, so the back end may see one twice. `Message.id` helps to notice. The same goes for messages to the device.
- **The hub ends the connection when a token expires**, every hour by default (`Options.token_life`). The client comes back with a fresh one, and nothing is lost.
- The hub answers what it doesn't like by hanging up. So the client checks sizes, ids and property names itself, and fails before it sends.
- On a hub of the basic tier, set `Options.listen` to `false`: it has no twin, calls or messages to devices.
- Run one program per device. Two with the same identity push each other out, over and over.

Not supported: certificates as a login, provisioning (DPS), uploading files, web proxies, inputs and outputs of IoT Edge modules, and the back end's side.

## SignalR quick start

SignalR isn't a message broker: a client calls methods of a hub on a .NET server, and the server calls methods of the client.

```blood
priv fn run() needs { vircolac.Transport, std.tasks.Tasks, std.sys.Random, std.sys.Stdio } fails { vircolac.signalr.Error } {
    let client = vircolac.signalr.Client.open("http://localhost:5000/chat", vircolac.signalr.Options {})?
    defer vircolac.signalr.Client.release(move client)
    scope {
        let io = fork { client.run() }
        defer client.close(move io)

        let sum = client.invoke("Add", [std.json.Value.from_u64(40), std.json.Value.from_u64(2)], std.time.seconds(10))?
        std.sys.Stdio.eprintln("the server says $sum")
        while client.next() is .Some(event) {
            match event {
                .Call(call) => std.sys.Stdio.eprintln("${call.target}: ${call.arguments}"),
                .Back { .. } => std.sys.Stdio.eprintln("connected again"),
            }
        }
    }
}
```

`main` looks as in the quick start for NATS. Over `https://` it needs the TLS layer too.

- `invoke` waits for the result of a method. `send` doesn't, and never says if the method failed or doesn't exist.
- **Closing right after `send` can lose calls.** All of them go out, but ASP.NET Core drops those that it hasn't started when a client leaves. End with an `invoke`, which waits its turn.
- `stream` calls a method that has a stream of results: read them with `next`, then give it back with `client.end`. The server can't be slowed down, so a stream whose reader falls behind by more than `capacity` results ends with `.Slow`.
- `client.next()` brings what the server calls. If `call.wants_answer()`, the server waits for `client.answer` or `client.refuse`. Beyond `Options.inbox` unread calls, new ones are dropped, counted in `client.dropped()`, and refused if the server waits.
- **Nothing is repeated or kept when a connection breaks**, unless it can be resumed: see below. What waits fails with `.Conn`, and the method may have run or not. Until the client is back, `send` and `invoke` fail at once. `Event.Back` says that it is: the server sees a new client with a new `connection_id()`, so join groups again and fetch what may have been missed.
- When the server ends the connection for good, the client stops with `.Ended`. ASP.NET Core also does that when a hub calls `Context.Abort()`.
- **Servers accept messages of up to 32 KiB** unless `MaximumReceiveMessageSize` is set, and hang up on larger ones. The reason they give is the same for every mistake.
- `Options.token` is sent as `Authorization: Bearer`. `client.login` sets another one for the next connection, and without a WebSocket for the next request. If the server sends the client on to another, as Azure SignalR Service does, that one gets neither your token nor your headers, only the token that came with the redirect. That service itself was never tried.

### Streams to the server

For a method such as `Task<long> Sum(IAsyncEnumerable<int> numbers)`:

```blood
priv fn sum(client: vircolac.signalr.Client, numbers: Vec<u64>) -> std.json.Value fails { vircolac.signalr.Error } {
    let call = client.start("Sum", [], 1)?
    defer client.forget(move call)
    for n in numbers { client.push(call.uploads[0], std.json.Value.from_u64(n))? }
    client.finish(call.uploads[0])?
    call.result(std.time.seconds(10))?
}
```

- `start` calls a method and comes back at once. Its last argument is how many streams the method reads. Leave those parameters out of the arguments: `call.uploads` has them in the order of the method.
- `exchange` does the same for a method that also has a stream of results. Read them with `next`, and give the stream back with `client.end`.
- `fail_upload` ends a stream with an error instead of `finish`. `forget` does that for all streams that are still open, if the method is still running.
- A method may end before it has read everything. `push` then fails with `.Invalid(.Finished)`, and `result` says how it ended.
- **A method that ends early can cost you the connection.** If more than 10 items are still unread then, ASP.NET Core 10 fails on the next one and hangs up for good: the client stops with `.Ended`, whatever else it was doing. Other clients get the same. Let the method read its streams to the end, or raise `StreamBufferCapacity`.
- An item of the wrong type fails the method, not `push`.
- **A slow method holds up the whole connection.** ASP.NET Core keeps 10 unread items of a stream (`StreamBufferCapacity`) and then reads nothing more from this client until the method goes on. Other calls wait meanwhile, so use a second client for them.
- A stream ends with its connection: `push` then fails with `.Conn`, and so does `result`.

### Without WebSockets

Some networks don't let WebSockets through. The client then goes on with server-sent events, and if that fails too, with long polling. `client.way()` tells which one it took, and `Options.ways` which ones to try, in order:

```blood
vircolac.signalr.Options { ways: [.WebSockets, .LongPolling] }
```

- Every new connection starts with the first way again. A way that gets no answer costs `connect_timeout`, so leave out what you know doesn't work.
- Everything works as over a WebSocket, except resuming a connection. A message whose request got no answer isn't sent again, because the server may have it: calls fail with `.Conn`.
- Server-sent events can't carry MessagePack.
- Both send each batch as an HTTP request of its own, and wait for the answer before the next. On a slow network that shows.
- For long polling, a proxy in between has to allow requests that take 90 seconds, or `LongPolling.PollTimeout` on the server has to be shorter. More than 2 minutes there is too long for the client.
- With several servers behind a load balancer, all requests of a connection have to reach the same one. The client sends the cookies of the negotiation back, which is how most balancers do it. We didn't try that with a real one.

### Resuming a connection

`Options { resume: .Some(std.time.seconds(15)) }` lets the client go on with the same connection after a short break. The server has to allow it (.NET 8 or later):

```csharp
app.MapHub<ChatHub>("/chat", o => o.AllowStatefulReconnects = true);
```

- Calls and streams of results just take longer, and calls made meanwhile wait. Each message arrives once. The id and the groups stay, and there is no `Event.Back`. `client.resumes()` counts these breaks.
- If the time is up, or the server has forgotten the connection (after 15 seconds, or because it was restarted), the client connects anew: what waits fails with `.Conn`, and `Event.Back` comes. So handle that too.
- **Not in the middle of a stream to the server.** ASP.NET Core 10 doesn't always count the items of such streams, and going on with the wrong count would lose calls or run them twice. After one, a connection can be resumed again once the server has confirmed everything that was sent. It does so every second, so there has to be a short pause.
- **In MessagePack, not while a message of more than 1 KiB is unconfirmed.** If the break falls into its middle, the server could fill it up with bytes of the next one. In JSON it notices, and the client connects anew.
- **On the server, whoever sends to a group may wait for members whose connection is broken**, for some seconds. We saw that hold up other clients with much traffic in a common group.
- Messages count towards `max_pending` until the server confirms them.
- Only WebSockets can be resumed, and not with `skip_negotiation`.

### MessagePack

`Options { protocol: .MessagePack }` writes messages in MessagePack instead of JSON: smaller, and with bytes and dates of its own. The server needs the package `Microsoft.AspNetCore.SignalR.Protocols.MessagePack` and `AddSignalR().AddMessagePackProtocol()`. If it doesn't know MessagePack, `Client.open` fails with `.Rejected`, which says so.

All methods work as before, with values as in JSON. To send bytes or dates, use the methods that end in `_packed`, which take and return `msgpack.Value`:

```blood
priv fn picture(client: vircolac.signalr.Client, move bytes: Vec<u8>) -> Option<Vec<u8>> fails { vircolac.signalr.Error } {
    let taken: msgpack.Value = .Timestamp(msgpack.Timestamp.from_secs(1_767_225_600))
    let small = client.invoke_packed("Shrink", [.Bin(bytes), taken], std.time.seconds(10))?
    if small is .Bin(found) { .Some(found.clone()) } else { .None }
}
```

- There are `send_packed`, `invoke_packed`, `stream_packed`, `Stream.next_packed`, `Stream.next_packed_within` and `answer_packed`, for streams to the server `start_packed`, `Pending.result_packed`, `exchange_packed` and `push_packed`, and `call.packed()` has the arguments of a call. To name `msgpack` in your own code, add `Dep { name: "msgpack", source: .Blood }` to your `deps`. It needs no grant.
- They work with JSON too. What one protocol doesn't have is translated: bytes become text in base64 and dates text such as `2026-01-01T00:00:00Z`, which is what .NET expects there.
- **Nothing is translated from text to bytes or dates.** With MessagePack, .NET refuses a date as text. For a `byte[]` it takes the letters of a text as the bytes, base64 or not, and says nothing.
- **Names are written as in C#**: `Name`, not `name`. .NET ignores a name in the wrong case without a word.

Not supported: HTTP redirects (status 3xx) and web proxies.

## Adding it to a project

Core uses Blood's own `schedule` package, which needs the clock. Allow that in your `package.blood`:

```
grants: [Grant { source: .Blood, via: ["vircolac", "schedule"], caps: [.Clock] }]
```

Then add core first and the protocol after it. In the other order Blood asks for more grants:

```sh
blood pkg add github:aoprisan/vircolac@v0.16.6 --path core --name vircolac --caps Clock,Net,Random,Scheduler
blood pkg add github:aoprisan/vircolac@v0.16.6 --path nats --name vircolac.nats --caps Clock,Net,Random,Scheduler
blood pkg add github:aoprisan/vircolac@v0.16.6 --path mqtt --name vircolac.mqtt --caps Clock,Net,Random,Scheduler
blood pkg add github:aoprisan/vircolac@v0.16.6 --path amqp --name vircolac.amqp --caps Clock,Net,Random,Scheduler
blood pkg add github:aoprisan/vircolac@v0.16.6 --path kafka --name vircolac.kafka --caps Clock,Net,Random,Scheduler
blood pkg add github:aoprisan/vircolac@v0.16.6 --path iothub --name vircolac.iothub --caps Clock,Net,Random,Scheduler
blood pkg add github:aoprisan/vircolac@v0.16.6 --path signalr --name vircolac.signalr --caps Clock,Net,Random,Scheduler
```

Take only the protocols you need. `iothub` needs `mqtt` before it, and always `tls`, too.

For TLS, add a second grant, because Blood's `tls` package needs file access, and then the package. Do that only once core is in: with a grant for something that isn't there yet, Blood refuses to add anything.

```
grants: [
    Grant { source: .Blood, via: ["vircolac", "schedule"], caps: [.Clock] }
    Grant { source: .Blood, via: ["vircolac.tls", "tls"], caps: [.Fs] }
]
```

```sh
blood pkg add github:aoprisan/vircolac@v0.16.6 --path tls --name vircolac.tls --caps Clock,Fs,Net,Random,Scheduler
```

## Working on it

CI runs this on every push, the self-checks included, against a real NATS server, Mosquitto, RabbitMQ, Kafka and a .NET server.

```sh
just          # check, test, lint; needs no server. The first run takes about two minutes
just sim      # only the tests in virtual time
just selfcheck  # needs nats-server on localhost:4222
just jetstream-selfcheck  # needs nats-server -js on localhost:4222
just kv-selfcheck  # the same
just mqtt-selfcheck  # needs an MQTT broker on localhost:1883
just amqp-selfcheck  # needs RabbitMQ on localhost:5672
just kafka-selfcheck  # needs Kafka 4.0 or later on localhost:9092
just signalr-server  # needs .NET 10. Leave it running for the next one
just signalr-selfcheck  # needs signalr-server on localhost:5000
just iothub-selfcheck  # needs an Azure IoT Hub and IOTHUB_DEVICE_CONNECTION_STRING. Not part of CI
```

## Roadmap

Not planned for now: push consumers, leaf nodes.

## Licence

[MIT](LICENSE)
