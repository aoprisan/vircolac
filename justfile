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
