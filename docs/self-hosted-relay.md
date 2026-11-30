# Self-hosted group relay operations

Group transfers use one room on a relay built from this branch. The sender
can enable peer chunk exchange with `--p2p`.
Set the same private
`CROC_PASS` in the service environment and on each client. Run:

```sh
croc relay --host 0.0.0.0 --ports 9009,9010
croc --relay 127.0.0.1:9009 relay-check --ports 9009,9010 --timeout 8s
```

The readiness command checks framed ping/pong on each configured port and
creates and closes an authenticated distribution room on the control port. To verify
routing through a firewall, run it from a permitted external client as well.

A group of N receivers uses N+1 live connections. Admission limits apply
per listener, source IP and room. For shared-IP deployments, size the source
limit for expected joins and reconnects. `--max-connections` bounds live sockets,
`--max-rooms-open` bounds group rooms, and the group lifetime is 30 minutes.
Group state lives in memory. After a relay restart, the sender starts a new
session. See [group commands and deployment](mesh/README.md).

## Existing Docker image and private Compose example

Create a private UTF-8 password file outside the repository, containing 1..4096
bytes and readable by the container's `nobody` user through Docker secrets.
Set `CROC_RELAY_PASSWORD_FILE` to its absolute host path, then:

```sh
docker compose -f compose.multi.yml config --quiet
docker compose -f compose.multi.yml up --build --wait
docker compose -f compose.multi.yml exec -T relay /croc-entrypoint.sh --relay 127.0.0.1:9009 relay-check --ports 9009,9010
docker compose -f compose.multi.yml down
```

The existing Dockerfile builds native croc and croc-web. `CROC_PASS_FILE` is
read by the existing entrypoint, rejects an empty/oversized secret or simultaneous
`CROC_PASS`, and exports the password through the native environment flag, never
appending it to argv. Docker healthcheck uses the same entrypoint so secret-file
authentication is also checked. Avoid explicit `--pass` overrides when using it.

Compose publishes **loopback only**, uses a read-only filesystem, drops all
capabilities, disables privilege escalation, bounds RAM/CPU/PIDs/descriptors and
has a small temporary directory. For remote access, deliberately change the host
binding and firewall **both** declared TCP ports. Croc relay carries encrypted
file frames; it needs no plaintext storage volume. Password rotation requires
restart and coordinated client updates; active sessions will be interrupted.
Do not run this stateless example as a replacement for a `--store` deployment.

Local validation: Compose configuration and POSIX shell syntax were checked.
Docker daemon was unavailable on the development host; image build/start/health
is exercised by the operations CI job, not claimed as a local success.
