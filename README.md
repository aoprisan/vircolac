# vircolac

Message-broker clients for the [Blood](https://blood-lang.org) language: one repository, one package per protocol.

| Package | What it is | State |
|---|---|---|
| `vircolac` (`core/`) | Endpoints, the byte transport, framing, back-off, heartbeats | In use by both clients |
| `vircolac.nats` (`nats/`) | NATS client | Connect, publish, subscribe, request/reply, reconnect |
| `vircolac.mqtt` (`mqtt/`) | MQTT 5 and 3.1.1 client | Every quality of service, retained messages, wills, kept sessions, reconnect |
| `vircolac.tls` (`tls/`) | TLS 1.3 for any of the clients | In use by both |
| `vircolac.examples` (`examples/`) | Programs to run by hand | |

The packages share plumbing, not an interface: each client keeps its protocol's own API.

Blood is pre-alpha and so is this. It is pinned to Blood 0.0.25.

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

### When a server goes away

The client connects to the next server and subscribes again, with random, growing delays (`Options.reconnect`). It takes turns between the URLs you gave, separated by commas, and the servers the cluster announces (`Options.discover`). It gives up after 60 failures in a row and then stops; `attempts: 0` stops at once.

- Publishes made meanwhile are queued, up to `max_pending`.
- **Messages on their way when a connection breaks are lost**, in both directions, as in every core NATS client. `client.reconnects()` changes when that may have happened, and a `flush` fails if the connection breaks while it waits.
- A server that announces its shutdown is left in good order: the client first makes sure that it has everything, and that nothing it sent is still on the way. Messages that others publish during the move itself can be missed.
- A server that stops answering is given up after about six minutes. `Options.keep_alive` makes that shorter.
- `client.status()` tells whether it is connected, reconnecting or stopped, and why.

### TLS

Add the `vircolac.tls` package and put its layer on top of the plain one:

```blood
let roots = vircolac.tls.system_roots()?
provide { vircolac.Transport.Tcp, vircolac.tls.Tls(roots) } { .. }
```

`examples/secure.blood` is a whole program. For servers with a private certificate authority, use `vircolac.tls.roots_from_pem(pem)`.

- **Use `tls://` URLs.** Then the client never sends anything unencrypted, credentials included. With `nats://` it uses TLS only if the server's first, unencrypted message asks for it, and somebody on the way can change that message.
- For MQTT that is `mqtts://`, and there `mqtt://` never uses TLS.
- The certificate has to come from a trusted authority and carry the host name of the URL. There is no way to skip that. Servers the cluster announces by address have to carry the name of the server that announced them.
- Without the layer, `tls://` and `mqtts://` URLs and servers that require TLS are refused, never downgraded.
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
- MQTT 3.1.1 has no way to refuse a message. A broker that doesn't want one drops it, and the client can't tell.
- Set `client_id` and `resume: true` to pick up where the last run of the program left off, messages that came meanwhile included. Messages the program itself hadn't got rid of are not kept.

When the broker goes away, the client connects again as described for NATS. Then:

- Messages of `AtLeastOnce` and `ExactlyOnce` without an answer are sent again. Those of `AtMostOnce` on their way are lost.
- **`ExactlyOnce` needs a broker that keeps the session.** If it comes back without, a message may arrive twice. The client prefers that to losing it.
- If another client connects with the same id, this one stops instead of pushing back.

Not supported: topic aliases, subscription identifiers, enhanced authentication, WebSocket.

## Adding it to a project

Core uses Blood's own `schedule` package, which needs the clock. Allow that in your `package.blood`:

```
grants: [Grant { via: ["vircolac", "schedule"], caps: [.Clock] }]
```

Then add core first and the protocol after it. In the other order Blood asks for more grants:

```sh
blood pkg add github:aoprisan/vircolac@v0.1.0 --path core --name vircolac --caps Clock,Net,Random,Scheduler
blood pkg add github:aoprisan/vircolac@v0.1.0 --path nats --name vircolac.nats --caps Clock,Net,Random,Scheduler
blood pkg add github:aoprisan/vircolac@v0.1.0 --path mqtt --name vircolac.mqtt --caps Clock,Net,Random,Scheduler
```

Take only the protocols you need.

For TLS, add a second grant, because Blood's `tls` package needs file access, and then the package:

```
grants: [
    Grant { via: ["vircolac", "schedule"], caps: [.Clock] }
    Grant { via: ["vircolac.tls", "tls"], caps: [.Fs] }
]
```

```sh
blood pkg add github:aoprisan/vircolac@v0.1.0 --path tls --name vircolac.tls --caps Clock,Fs,Net,Random,Scheduler
```

`v0.1.0` isn't tagged yet. Until it is, put a full commit SHA after the `@`.

## Working on it

CI runs all of this on every push, both self-checks included, against a real NATS server and Mosquitto.

```sh
just          # check, test, lint; needs no server. The first run takes about two minutes
just sim      # only the tests in virtual time
just selfcheck  # needs nats-server on localhost:4222
just mqtt-selfcheck  # needs an MQTT broker on localhost:1883
```

## Roadmap

1. AMQP 0-9-1
2. Kafka

Not planned for now: JetStream, key-value and object stores, NKEY and JWT logins, WebSocket, leaf nodes.

## Licence

[MIT](LICENSE)
