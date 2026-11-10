# Experimental mesh operations

Mesh is opt-in. Native one-to-one, native multi and the original `send --mesh`
manifest foundation keep their own modes. Upgrade sender and receivers.
Current CLI coordination uses ordinary stock/public croc relay rooms; no relay
upgrade is needed. See [client-owned coordination](stock-relay.md) for commands,
admission limits and measured compatibility. Historical phase reports below
describe the former extended-relay backend.

For probe-free native/mesh selection before a file transfer, see
[`auto-transfer`](auto-transfer.md). It uses a separate a1 invitation and keeps
ordinary send/receive and explicit mesh commands unchanged.

## Commands and versions

`mesh-control` uses `m2-` for discovery only. `mesh-transfer` with `m3-` supports
one regular file up to32MiB and10 receivers, including verified restart. New
`mesh-transfer --scalable` uses `m4-` and signed `mesh-chunks-v2` negotiation:
one regular file up to2GiB,20 receivers, an8MiB authenticated manifest, bounded
degree-four peer topology and sessions of at most30minutes. A scalable receiver
recognizes `m4-` from `CROC_SECRET`. There is no silent m4-to-m3 downgrade.

```powershell
# Private relay: expose both ports only to your intended deployment.
$env:CROC_PASS = 'YOUR_PRIVATE_RELAY_PASSWORD'
.\bin\croc.exe relay --host 127.0.0.1 --ports 9009,9010 --source-join-limit 1024 --max-connections 512 --max-pending-handshakes 128 --max-pending-handshakes-per-source 128 --metrics

# A: source. Prints its invitation once; keep it private.
$env:CROC_PASS = 'YOUR_PRIVATE_RELAY_PASSWORD'
.\bin\croc.exe --relay 127.0.0.1:9009 mesh-transfer --scalable --listen dataset.bin --mesh-max-peers 20 --max-upload-rate 8MiB/s --duration 20m

# B: receiver, then explicitly consent to serving verified chunks.
$env:CROC_PASS = 'YOUR_PRIVATE_RELAY_PASSWORD'
$env:CROC_SECRET = 'm4-PASTE_INVITATION_HERE'
.\bin\croc.exe --relay 127.0.0.1:9009 mesh-transfer --out received-B --mesh-max-peers 20 --seed --max-upload-rate 1MiB/s --seed-concurrency 2 --duration 20m

# C/D/others: separate output directories and independent processes.
$env:CROC_SECRET = 'm4-PASTE_SAME_INVITATION_HERE'
.\bin\croc.exe --relay 127.0.0.1:9009 mesh-transfer --out received-C --mesh-max-peers 20 --resume --duration 20m
```

`--max-peers` and `--mesh-max-peers` are aliases. Set the same capacity on each
endpoint. Admission stays bounded; start large groups in waves or wait for each
`admitted` line before starting the next receiver. Seed is off by default, and
the aggregate payload ceiling is1MiB/s by default. `--per-link-upload-rate` and
the existing global `--throttleUpload` further restrict each link. `0` explicitly
removes a rate ceiling. `--seed-concurrency` allows1–4 serving workers per link;
request window `--inflight` stays1–4. Set `--request-timeout` up to10s for low
rates or high latency. `--metrics=false` disables numeric endpoint status;
relay numeric metrics are off unless `relay --metrics` is specified.

## Architecture and bounds

The source signs a SHA256 manifest over its PAKE-confirmed original channel.
The coordinator signs membership and pair tickets. A peer link uses a fresh
pair secret, PAKE, channel confirmation, directional payload keys and monotonic
AEAD nonce counters. v2 uses a separate capability key domain and a hard400,000
packet limit per direction; legacy limits remain10,000. Tickets still expire
within at most60s (default30s) and are renewed only by the live authority.

The scalable coordinator uses a deterministic degree-four ring over admitted
receivers, connected through the private relay; it does not form190 peer pairs
for20 receivers. The source retains one authenticated channel per receiver.
Topology changes revoke old tickets before offering replacements. Non-seeding
pairs are omitted. The scheduler scans a rotating512-chunk candidate window,
uses local rarity/load/failure scores, keeps only active request owners in its
timeout set and wakes on received frames. Endgame is bounded to two owners.
The native shared upload governor supplies token buckets and round-robin grants.

At most65,536 chunks of32KiB,20 source links or four peer links plus a source link
per receiver are expected in CLI scaling mode. Every link keeps bounded inbound
and outbound frame queues, four serving transactions, and up to four workers.
No whole-file chunk cache is retained; disk reads are at most one chunk per
worker and are rehashed before serving. Metadata and authenticated manifests
remain bounded; raising limits requires a new reviewed protocol change.

## Threat model and privacy

The relay may observe timing, traffic sizes and connections. It can deny service
or misroute ciphertext; it cannot authenticate a peer, sign a manifest/ticket or
decrypt the file. The invitation authorizes fresh admissions while the source is
active, so treat it as a secret and distribute it through a trusted channel.
There is no identity approval list beyond possession of that invitation and
source-issued leases. Default peer status and metrics contain no IP, invitation,
token, key, file content or user filename. Sender readiness deliberately displays
the invitation once. Do not publish raw readiness logs. Existing generic relay
error/debug logs may contain network endpoints; keep debug off in deployments.

An authorized malicious peer can lie about availability, stall or send bad data.
Every accepted chunk is checked against the source-authenticated manifest before
write/HAVE. Bad/malformed peers are banned for that receiver session. TTL,
deadlines, bounded attempts, cooldown/circuit breaker and queue limits contain
resource abuse; they cannot guarantee availability against colluding seeders.
Replay, wrong swarm, mismatched capability, wrong offset/size, forged ticket and
unexpected fields fail closed. This transfer path does not decompress input.
Root-scoped receivefs rejects traversal/symlinks and publishes without overwrite.

`--resume` checkpoints are encrypted local hints, not membership credentials.
Restart requires the same invitation/output and fresh source admission, followed
by hashing actual disk bytes. Partial checkpoint TTL remains five minutes;
sender restart is unsupported. `--continue-peers` permits only already signed,
unexpired pair links to continue after source loss, with complete availability.
The only complete seeder may be outside a receiver's bounded peer neighborhood;
bytes existing elsewhere in the swarm do not imply a usable authorized link.
Missing data yields `insufficient availability`; no offline join/renewal exists.
Explicit authenticated revocation terminates membership. Revocation cannot erase
downloaded bytes or instantly reach an offline node; existing ticket TTL bounds
that exposure. It revokes current leases/links, not knowledge of an invitation;
a bearer may request a fresh identity while that invitation remains active.
End the session/rotate the invitation to withdraw bearer access. See
[phase04](phase-04.md) for crash and recovery details.

## Transport and compatibility

Native croc already has Tailcat direct/DERP, including per-receiver hybrid multi
and authenticated recovery. Mesh peer links currently use the PAKE-confirmed
relay control transport. `--mesh-relay-only` defaults to true; setting it false
returns a clear unsupported-transport error. There is no claim of NAT traversal,
automatic peer direct paths or production WAN readiness. The benchmark harness
separately verifies actual native Tailcat direct routes instead of relabeling
relay traffic as direct. Reusing that native file-Client transport for mesh pair
streams would require a reviewed adapter; no plaintext shortcut was added.

A future peer hybrid adapter can reuse actual native `tailcattransport.Prepare`,
`ListenPrepared`, `ValidateOffer` and `Dial` APIs. It must negotiate a separate
signed ticket capability, derive a new ticket/attempt-bound transport key from
the confirmed pair PAKE, exchange the native offer on that authenticated channel,
and pin the self-hosted TLS DERP region. A network setup timeout may select a
fresh authenticated relay attempt only when the negotiated policy permits it;
authentication/protocol failures must terminate rather than trigger downgrade.
Native `isMultiRouteProtocolError` already separates those classes for file
transfers. Switching paths must use fresh session keys/counters or retain a
single continuous authenticated stream, never reset a nonce under an old key.
Path telemetry can expose only route enums. This is a design boundary, not an
implemented peer direct feature or a new exported API.

m3 and ordinary native/m1 transfers retain their negotiation and formats.
Older mesh-transfer clients reject m4 invitations and must upgrade. In native
receive/send, new clients explicitly reserve m4 so it cannot enter legacy/public
discovery. Directory transfer in mesh remains unsupported. For many small files,
the benchmark uses the same deterministic ZIP_STORED adapter in every mode and
checks every member; it does not claim native multi-file mesh support.

## Deployment, troubleshooting and release gate

`compose.mesh.yml` extends the existing hardened relay image: loopback published
ports, read-only filesystem, dropped capabilities, no-new-privileges, process,
memory, socket and handshake limits. It uses `CROC_RELAY_PASSWORD_FILE` as a
Compose secret; the entrypoint passes the secret through environment, not argv.
For file-backed Compose secrets, arrange read access for container UID65534
while keeping the host parent directory private, or use a managed secret store;
do not assume standalone Compose remaps a file's host ownership/permissions.
`CROC_SECRET_FILE` optionally loads an invitation for containerized endpoints and
rejects simultaneous inline/file settings. Do not mount source files on a relay.
The separate `compose.mesh-netem.yml` laboratory grants NET_ADMIN only inside
its isolated relay namespace; it has no published ports or host-network changes.

- `admission rejected`: check private relay/password, upgraded endpoints, pending
  quota, remaining join budget and consistent max-peers. Stagger a large group.
- `checkpoint rejected`: use the same live source/manifest and invitation; an
  expired/wrong checkpoint requires a fresh output directory.
- `insufficient availability`: a needed verified chunk has no live authorized
  source. Restore the original sender or restart with a still-valid source;
  unauthenticated availability cannot authorize an offline restart.
- Timeouts/slow transfer: lower per-link window/concurrency or increase the
  request deadline within its bound; a very low byte ceiling may need over10s
  for one32KiB chunk and is outside this request policy.

Before any experimental release: require clean vet/go-fix, full Linux suite,
targeted races on Linux/Windows/macOS, codec/manifest fuzzing, actual peer DATA
with SHA256, legacy/native regressions,20-receiver checks, resume/churn/revoke,
Docker secret/readiness and isolated netem gates. Review raw benchmark artifacts,
limits and threat model. Do not move tags manually: the repository's Prepare
Release workflow still owns release versions/tags/artifacts. This phase does not
publish a release or modify public infrastructure.

See [benchmark methodology and measured results](benchmark.md) and
[phase05 implementation/validation](phase-05.md).
