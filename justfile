# Needs Blood 0.0.28 on PATH. Only the examples and self-checks at the end need a server.

default: check test lint

check:
    blood check --all-errors

test:
    blood test

lint:
    blood lint

# Only the tests in virtual time, on the VM
sim:
    blood test --engine vm -k sim

# The rest needs a server: `nats-server` on localhost:4222

example-publish subject text:
    blood run vircolac.examples.publish.main -- {{subject}} {{text}}

example-subscribe filter:
    blood run vircolac.examples.subscribe.main -- '{{filter}}'

example-request subject text:
    blood run vircolac.examples.request.main -- {{subject}} {{text}}

# Over TLS: `just example-secure tls://HOST ca.pem`
example-secure *args:
    blood run vircolac.examples.secure.main -- {{args}}

# Check the client against the real server
selfcheck:
    blood run vircolac.examples.selfcheck.main

# The same for JetStream. Needs `nats-server -js`
jetstream-selfcheck *args:
    blood run vircolac.examples.jetstream_selfcheck.main -- {{args}}

# The same for the key-value store
kv-selfcheck *args:
    blood run vircolac.examples.kv_selfcheck.main -- {{args}}

# Plain NATS is enough
service-selfcheck *args:
    blood run vircolac.examples.service_selfcheck.main -- {{args}}

# Needs `nats-server -js`
object-selfcheck *args:
    blood run vircolac.examples.object_selfcheck.main -- {{args}}

# Logs in with a key. Needs `nats-server -c examples/nats-login/jwt.conf`
login-selfcheck url="nats://127.0.0.1:4222" file="examples/nats-login/user.creds":
    blood run vircolac.examples.login_selfcheck.main -- {{url}} {{file}}

# The rest needs an MQTT broker, such as Mosquitto, on localhost:1883

example-mqtt-publish topic text:
    blood run vircolac.examples.mqtt_publish.main -- {{topic}} {{text}}

example-mqtt-subscribe filter:
    blood run vircolac.examples.mqtt_subscribe.main -- '{{filter}}'

# Over TLS: `just mqtt-selfcheck mqtts://HOST ca.pem`
mqtt-selfcheck *args:
    blood run vircolac.examples.mqtt_selfcheck.main -- {{args}}

# The rest needs RabbitMQ on localhost:5672

example-amqp-publish queue text:
    blood run vircolac.examples.amqp_publish.main -- {{queue}} {{text}}

example-amqp-consume queue:
    blood run vircolac.examples.amqp_consume.main -- {{queue}}

# Over TLS: `just amqp-selfcheck amqps://HOST ca.pem`
amqp-selfcheck *args:
    blood run vircolac.examples.amqp_selfcheck.main -- {{args}}

# The rest needs Kafka 4.0 or later on localhost:9092

example-kafka-publish topic text:
    blood run vircolac.examples.kafka_publish.main -- {{topic}} {{text}}

example-kafka-consume topic group:
    blood run vircolac.examples.kafka_consume.main -- {{topic}} {{group}}

# Copies a topic, each message exactly once. The id has to differ between copies that run together
example-kafka-copy from to id:
    blood run vircolac.examples.kafka_copy.main -- kafka://localhost {{from}} {{to}} {{id}}

# Over TLS: `just kafka-selfcheck kafkas://HOST ca.pem`
kafka-selfcheck *args:
    blood run vircolac.examples.kafka_selfcheck.main -- {{args}}

# The rest needs the .NET 10 SDK

# A SignalR server on localhost:5000, for the self-check
signalr-server:
    dotnet run --project examples/signalr-server -c Release --urls http://localhost:5000

# Over TLS: `just signalr-selfcheck https://HOST ca.pem`
signalr-selfcheck *args:
    blood run vircolac.examples.signalr_selfcheck.main -- {{args}}

# The rest needs an Azure IoT Hub. The device's connection string comes from the variable
# IOTHUB_DEVICE_CONNECTION_STRING, and has to be the one of the device endpoint

example-iothub-device:
    blood run vircolac.examples.iothub_device.main

# Use a device made for this: it sends 200 messages and reports a property
iothub-selfcheck *args:
    blood run vircolac.examples.iothub_selfcheck.main -- {{args}}
