# Needs Blood 0.0.25 on PATH. Nothing here needs a NATS server except the `example-*` targets.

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
