# Self-hosted multi relay operations

Use this fork on relay and clients. The croc control relay and a TLS DERP
bootstrap are separate services. The Compose example hosts the croc relay only.
Multi defaults to relay; an existing phase04 deployment needs no DERP service.

## Native deployment and readiness

Set `CROC_PASS` privately in the service environment on relay and clients (or
use an interactive secret manager). Do not put the invitation or password in
shell history, process arguments or central logs. The relay password controls
admission; each child still uses independent PAKE and end-to-end encryption.

```sh
croc relay --host 0.0.0.0 --ports 9009,9010 --max-connections 256 --max-pending-handshakes 128 --max-pending-handshakes-per-source 64 --source-join-limit 256 --max-rooms-open 256 --room-ttl 30m --room-cleanup-interval 30s
croc --relay 127.0.0.1:9009 relay-check --ports 9009,9010 --timeout 8s
```

Readiness tests native framed ping/pong on each configured port, then a short
authenticated scaled parent on the control port. It allocates no child or file,
prints no invitation, and closes the parent immediately. Wrong password,
unsupported relay, unrelated TCP service or unavailable data port fails with
a bounded, redacted error. TCP connect alone is insufficient. Run checks from
both the container and a permitted external client to verify firewall routing.

| Control | Scope/default | Operational use |
| --- | --- | --- |
| `--max-connections` / `CROC_MAX_CONNECTIONS` | 512 live accepted sockets per port | Includes parents, waiting and paired sockets, not just handshakes |
| `--max-pending-handshakes` | 64 per port | Bound unauthenticated work |
| `--max-pending-handshakes-per-source` | 32 per source/port | Tune for legitimate shared NAT |
| `--first-message-timeout`, `--handshake-timeout` | Existing bounded relay deadlines | Bound silent/partial clients |
| `--max-rooms-open` | Existing waiting-room cap per port | Oldest waiting-room eviction, with sockets closed |
| `--source-join-limit`, `--room-join-limit`, `--join-limit-window` | Existing sliding-window admission | Explicitly raise source joins for controlled multi/NAT tests |
| `--room-ttl`, `--room-cleanup-interval` | 3h / 10m defaults; Compose uses 30m / 30s | New CLI/env wiring to existing per-port room expiration; independent from parent TTL |
| `relay-check --timeout` | 8s; accepts 1s..30s | Whole check deadline, including authentication |

Inspect `croc relay --help` for the exact current defaults. Capacity planning:
one relay pair costs two live sockets on its port; a parent costs one on the
control port. Reserve headroom for authentication, reconnects, probes and other
sessions. A 256-socket cap is per listener, so two ports can accept 512 sockets
in total. Set the OS file descriptor limit above the sum plus process overhead.
The cap closes excess sockets rather than buffering unbounded work.

Parent registrations and recovery registries are memory-only. Source death
closes its parent, cancels children and releases slots; relay restart loses all
parents. Clients report bounded errors instead of pretending to resume a lost
registry. Restart sender with a new invitation; verified existing files are
rehashed. Do not back up live registry state or copy one receiver's checkpoint
to another receiver. Preserve source data and private receiver output directories
if application-level backup is required. `.croc-resume` is encrypted but sensitive.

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

## Self-hosted TLS DERP bootstrap for optional hybrid mode

Deploy a standard Tailscale-compatible DERP server with a valid TLS certificate;
allow its TLS TCP endpoint, optional STUN UDP endpoint, and native client UDP
traffic as appropriate. A production server needs its own service operations,
access policy, certificate renewal and capacity planning. This fork does not
install or expose a public DERP service for you.

Example region configuration for a deployment you own:

```json
{
  "RegionID": 1,
  "RegionCode": "private",
  "Nodes": [{
    "Name": "private-1",
    "RegionID": 1,
    "HostName": "derp.your-domain.example",
    "DERPPort": 443,
    "STUNPort": 3478
  }]
}
```

Save as `region.json` on the sender and use the command in README. This file
contains public routing data, not PAKE/private keys. TLS hostname verification
stays enabled. For a pinned certificate, `CertName` can be
`sha256-raw:` followed by the 64 hexadecimal digits of SHA-256 over the DER
certificate; provision/update the pin through a trusted channel. The private
test fixture generates a short-lived certificate and supplies the exact pin.
Do not set `InsecureForTests`; both file loading and received offers reject it.

The parser bounds input to 64KiB, rejects unknown/trailing JSON, limits nodes to
16, checks region/port/pin structure, and the native wire offer remains bounded
to 4KiB. A large region can therefore fail the stricter wire-offer limit: use a
small region. Native offer validation also checks its PAKE-derived sender node
identity. Each source child gets its own cloned configuration and endpoints.
Receivers learn routing through encrypted authenticated child control messages;
they do not need a separate region flag. Endpoint compromise or a holder of the
invitation remains inside the sharing trust boundary described in the threat model.

The fork does not promise direct reachability across every NAT. Its existing
Tailcat engine can switch direct/DERP internally. Auto selects authenticated croc
relay if setup misses its bounded selection window; a later data disconnect
uses the encrypted recovery checkpoint and a fresh child. Strict `derp` means
Tailcat required, not DERP-only traffic, and never silently downgrades to croc.

## Rollback and observation

Monitor exit codes, health status, per-receiver `attempt`, `transport`, `sent`,
`recovered`, `verified`, and `multi_metrics` active/authenticating/queue/in-flight,
payload rate, reconnect/failure counters, heap and goroutines. A failed attempt
can coexist with an eventually verified completion; counters are not a count of
permanently failed receiver identities. Progress uses fixed route labels, not
endpoint addresses. The operator-facing invitation is intentionally displayed
once for sharing; treat captured terminal output as private.

First rollback: keep binaries and select `--transport relay`, omitting
`--tailcat-region`. If reverting to phase04 (`a8969781`), stop old sessions first
and deploy compatible clients together; its default relay/resume behavior is
preserved. Do not downgrade mid-session or expect an old binary to understand
`multi-hybrid-v1`. See the fork release checklist for complete release gates.
