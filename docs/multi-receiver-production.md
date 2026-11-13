# Phase05: independent hybrid transport and production hardening

> Historical documentation for the multi-room implementation. Use [current group commands](mesh/README.md) for the current build.

Base `a89697817a2753b0231dad92c60cbdbaf0fa2f1e` (phase04, `origin/main`).
Implementation branch `feat/multi-transport-production`. Module remains
`github.com/schollz/croc/v11`, Go 1.27.3; no dependency/version/release-tag change.
Phases01–04 were verified in the actual checkout before implementation.

## Audit and resulting behavior

The checkout already implements native Tailcat, a WireGuard/netstack data plane
with direct UDP and TLS DERP bootstrap/fallback. Single transfers default to
`auto`, have a 128MiB eligibility threshold, staged relay setup (350ms delay,
8s selection), PAKE-derived node identities and bounded native streams. The
public flag `derp` means require Tailcat, which can itself use direct paths.
Legacy LAN discovery starts a local croc TCP relay and is a separate mechanism.
Multi previously forced croc relay and disabled that legacy discovery. Phase04
already provides per-child PAKE, native data workers, authenticated recovery,
whole-file SHA receipts and a parent-wide bounded round-robin payload scheduler.

This phase reuses those implementations. Default multi still uses croc relay;
only explicit `--transport auto/derp` opts into hybrid. It requires resume and
an explicit self-hosted TLS DERP region, so hybrid never fetches the public DERP
map. Each child gets an independent Client, endpoint identity, cloned bootstrap
configuration, tracker and scheduler lane. No direct-TCP handshake, swarm,
multicast or shared mutable file buffer was added. Legacy local-relay discovery
and automatic IPv6 relay discovery remain disabled for multi; Tailcat supplies
native UDP/LAN paths when available. Actual WAN/NAT and IPv6-only operation was
not established by local tests.

`MultiConfig` adds `Transport` (empty defaults to relay) and `Tailcat`
(`*tailcattransport.Config` with `BootstrapRegion`). The CLI accepts
`send --tailcat-region FILE` only with explicit multi auto/derp and `--multi-resume`.
The configured region parser enforces TLS verification, structure and size
bounds. Up to eight native Tailcat streams feed the existing bounded scheduler;
all routes share the same `--max-upload-rate` payload budget.

## Authentication, selection and recovery

New peers negotiate `multi-hybrid-v1` alongside existing lifecycle and resume
features. Explicit hybrid rejects old receivers with an upgrade error; default
multi relay retains phase04 handshake ordering and compatibility. Only hybrid
defers route activation until the encrypted recovery grant/proof is complete.
There is no unauthenticated route preference or bypass of PAKE confirmation.

Auto hybrid attempts native Tailcat even below the single-transfer threshold.
It gives bootstrap/direct setup a 5s head start within the existing bounded
selection window, then commits ordinary encrypted croc relay if unavailable.
The single-transfer threshold and staged delay remain unchanged. Native meow
registration is retried idempotently at most 16 times with 500ms child contexts:
initial netcheck can rebind the DERP socket and lose the first registration.
Retries retain the same PAKE-derived identity and respect parent cancellation.
Wrong TLS pins are not accepted, even to make bootstrap succeed.

When an established Tailcat connection fails in auto, the receiver persists an
encrypted `PreferRelay` checkpoint flag. On its next fresh child it proves its
existing recovery identity, then requests croc relay through encrypted recovery
request `Num=1`. The sender applies that preference only after the existing
mutual proof/grant succeeds. Existing blocks are rehashed, and final SHA-256
receipt remains required. Other child sessions do not restart. Strict `derp`
does not permit this downgrade. Malformed/oversized offers, protocol errors,
PAKE failures and recovery validation errors are fatal, not route retries.

Native Tailcat can change direct/DERP paths internally without creating a new
child attempt. A broken data connection recovers through a fresh child; this
is verified resume, not seamless socket migration. Existing recovery limits
remain five leases and a two-minute window, bounded by the parent. If source
or parent relay restarts, registry state is lost; clients fail safely and an
operator must start a new source session.

`ReceiverSnapshot.Transport` and both progress renderers expose a fixed allowlist:
`croc-relay`, `tailcat-direct`, `tailcat-derp`, `tailcat-connecting`. Endpoint IPs,
node keys and raw Tailcat log lines do not become progress metadata. Terminal
trackers cannot mutate after completion. See the [threat model](multi-receiver-threat-model.md).

## Relay and deployment changes

`--max-connections` (default 512, env `CROC_MAX_CONNECTIONS`) caps every live
socket per listener, including paired transfers and parents. Raw TCP sockets
are tracked rather than wrapped, preserving native pipe fast paths/half-close.
Handshake failure, room denial/eviction, paired close, parent close and shutdown
release tracking idempotently. A previously unclosed third socket denied by a
full room is now closed. Room deletion releases its lock before closing sockets.
Existing pending-handshake, room TTL and join-admission bounds remain active.
CLI `--room-ttl` / `--room-cleanup-interval` (env `CROC_ROOM_TTL` /
`CROC_ROOM_CLEANUP_INTERVAL`) now configure the existing expiration engine on
both control and data ports, preserving its 3h/10m defaults. Nonpositive values
are rejected. An actual two-port CLI test verifies expiration and cancellation.

`relay-check` checks declared ports with framed ping/pong, then authenticates a
short-lived scaled parent. It has a whole-operation deadline and redacted errors;
an arbitrary accepting TCP listener is not healthy. The existing Dockerfile's
healthcheck invokes it through the existing entrypoint, which now supports
bounded `CROC_PASS_FILE` secrets without putting passwords in argv. A private,
resource-limited `compose.multi.yml` extends that image. Build context excludes
generated binaries/artifacts, and CI keeps secret files outside that context.
See [self-host operations, region JSON and rollback](self-hosted-relay.md).

## Reproduce the real process tests

From the repository root, build the production binaries and the private test
helper. The helper closes actual Tailcat data streams at 50% while leaving the
control channel intact; it adds no test-only public CLI flag.

```sh
python -c "from pathlib import Path; Path('bin').mkdir(exist_ok=True)"
go build -o bin/croc-phase5.exe .
go build -tags croc_no_tailcat -o bin/croc-phase5-relay.exe .
go test -c -o bin/croc-phase5-e2e.test.exe ./src/croc
go build -o bin/transport-fixture.exe ./scripts/transport-fixture
python -B scripts/multi_transport_e2e.py --binary bin/croc-phase5.exe --relay-only bin/croc-phase5-relay.exe --fixture bin/transport-fixture.exe --drop-helper bin/croc-phase5-e2e.test.exe --timeout 120 --output mixed.json
python -B scripts/multi_e2e.py --binary bin/croc-phase5.exe --resume
python -B scripts/multi_lifecycle_e2e.py --binary bin/croc-phase5.exe
python -B scripts/multi_resume_e2e.py --binary bin/croc-phase5.exe --rate 4MiB/s
```

The mixed test owns its loopback croc relay and short-lived pinned-TLS DERP
fixture. A and D establish real direct UDP paths; the fixture is then terminated.
B/E are real relay-only builds. C joins after bootstrap is unavailable and
selects croc relay after the bounded setup attempt. E joins during transfer.
Actual A data-stream loss triggers automatic authenticated recovery. Temporary
directories, per-process logs, children and sampler threads are reaped on failure.
There are no public endpoints or OS-wide firewall modifications.

Observed 16MiB result (`phase05-mixed-auto-recovery.json`):

```text
PASS: five real receivers, late join, SHA256 match; independent transport and bounded upload
PASS: A direct path lost, stable identity resumed via relay; B/C/D/E stayed on attempt 1
A attempt=2 sent=8388608 recovered=8388608 verified=16777216 transport=croc-relay
D attempt=1 sent=16777216 recovered=0 verified=16777216 transport=tailcat-direct
B/C/E attempt=1 verified=16777216 transport=croc-relay
SHA256 7246d42c0aae1ef5d47d1ae093d76be120a39c28877f73854a4656b9af6b0506
```

The SHA string is the fixture digest, not an invitation. Final queue/in-flight
counts are zero; the parent counts one failed attempt and one reconnect, with
five successfully verified receivers. Final A upload plus recovered bytes equals
its total. Total budget is 8MiB/s, optional per-receiver cap 4MiB/s.

For actual frozen-client/relay-stop tests, build the historical trees from Git
archives, without modifying the working tree (the CI operations job shows the
exact build commands). Pre-multi base is
`ebcdc31b413991e4892260b9f43697eb1797f7ca`; previous multi is the phase04 base above:

```sh
python -B scripts/multi_ops_e2e.py --binary bin/croc-phase5.exe --old bin/croc-phase5-old.exe --previous bin/croc-phase04-frozen.exe --output ops.json
```

Observed compatibility/operations results, recorded in `phase05-ops.json`:

| Actual endpoints / condition | Result |
| --- | --- |
| Frozen pre-multi old sender → old receiver, upgraded private relay | SHA PASS |
| New single → old; old single → new; new single → new | All SHA PASS |
| New default multi/resume → frozen phase04 receiver | SHA PASS |
| Explicit new hybrid → frozen phase04 receiver | Clear `multi-hybrid-v1` upgrade rejection |
| New multi → actual pre-multi relay | Clean bounded relay upgrade error |
| Five active transfers, real relay kill + restart | Source/receivers exit with errors, no false completion, stale parent rejected |
| Browser multi | Unsupported; no claim of compatibility |

Single compatibility fixture SHA-256:
`9bb89d38d1665b524fdc2aa75838c7b8e71d8904144d4b061700b88f61a61fe5`.
Existing recovery regression additionally passed alternating B/C outages, process
restart, duplicate-token rejection, 0/100% destinations, small/empty files/folder,
D attempt1 and SHA checks. File/socket handles before/after were 9→10 (allowed
transient allowance 2); all Windows handles 200→279 include cached runtime Events.

## Final benchmark against the actual phase04 commit

Host: Windows11 10.0.26200, Intel i9-11950H, 16 logical CPUs, Go1.27.3,
Python3.14.2. Five separate local receiver processes; private croc relay, native
UDP direct for A/D in mixed mode. Each file repeats a deterministic 1MiB SHAKE
block, compression disabled; every destination is hashed. This is local mixed
transport, **not measured LAN/WAN or a NAT simulation**. One run per condition,
sequential cases; no statistical speedup claim. The baseline was rebuilt from
the exact phase04 Git archive, not an older binary with a misleading filename.

| Case (5 receivers) | MiB each | Wall s | Useful aggregate MiB/s | Source CPU s | Peak source RSS MiB | Peak Go heap MiB / goroutines |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Phase04 relay, 8MiB/s global / 4MiB/s each | 16 | 10.647 | 7.514 | 0.250 | 26.83 | 4.11 / 36 |
| Phase05 relay, same limits | 16 | 10.605 | 7.544 | 0.453 | 27.24 | 4.01 / 36 |
| Phase05 mixed, actual A disconnect/recovery, same limits | 16 | 15.080 | 5.305 | 1.406 | 43.01 | 9.24 / 338 |
| Phase04 relay, unlimited | 800 | 13.823 | 289.379 | 22.000 | 28.18 | 3.93 / 35 |
| Phase05 relay, unlimited | 800 | 14.456 | 276.697 | 22.203 | 28.23 | 3.68 / 35 |
| Phase05 mixed, unlimited, no A interruption | 800 | 23.652 | 169.118 | 95.984 | 112.50 | 68.61 / 339 |

All six cases completed 5/5 verified files (30/30 destinations); all queues and
in-flight counters were zero at completion. CPU/RSS/handles sampled at 50ms;
CPU is sampled process user+kernel time, not percent or all-machine utilization.
Wall includes setup, late join, transfer and final verification. Useful throughput
is `5 × fixture MiB / source wall`; frame counters separately include encryption
overhead and retransmission if any. Phase04 lacks route telemetry, so its explicit
relay mode is labeled from the requested/audited policy in that record.

Default relay performance was similar in these single measurements (800MiB
candidate 4.4% lower aggregate throughput); mixed native Tailcat cost more CPU,
heap and setup time on this one host, and was slower. The 16MiB recovery case
took 4.476s longer than relay; that difference includes hybrid setup/offline
bootstrap as well as recovery and is **not isolated reconnect latency**. No
micro-optimization or claim of faster real LAN/WAN throughput follows from this.

Large fixture SHA-256:
`f90cc55d4b4056fcb19eeb33b4b4ce4f92d376389e11d54479d27e9cef572aed`.
Raw measured reports and binary hashes: [JSON/CSV](benchmarks/phase05-summary.csv),
`phase05-baseline-relay-{16,800}.json`, `phase05-relay-{16,800}.json`,
`phase05-mixed-auto-recovery.json`, `phase05-mixed-800.json` in that directory.
Rerun the mixed command above without `--drop-helper`, adding
`--mib 800 --rate 0 --per-receiver-rate 0 --timeout 180`; add `--transport relay`
for relay cases. Use the frozen phase04 binary for both binary arguments in the
baseline case. Preserve conditions when interpreting results.

## Validation status and remaining limits

- PASS: focused multi/Tailcat/staged/connection/CLI/termui tests with `-race`;
  full `src/tcp`, `src/tailcattransport`, `receivefs`, `redact`, `pakekey` races;
  actual pinned TLS payload and wrong-certificate/cancellation tests.
- PASS: the actual five-receiver mixed test also ran with race-instrumented
  sender, relay, Tailcat receivers and data-drop helper; no race reports, 5/5
  verified, A attempt2 and B/C/D/E attempt1. See `phase05-mixed-race.json`.
  Its instrumented timing is validation evidence, not the performance baseline.
- PASS: relay-only build/regressions, production full build, relevant `go vet`,
  repository `go fix -diff ./...` with empty diff, existing phases01–04 real
  process E2E and all compatibility/stop/restart cases above.
- `go test ./...` was executed, **not all green on Windows**. Failures match the
  existing phase04 platform groups: CLI POSIX permissions/Unix SSH string;
  croc symlink privileges; installer `/bin/bash`, platform/line-ending artifacts
  and POSIX file mode; utils renaming an open directory. Exact named failures
  remain documented in [phase04](multi-receiver-benchmark.md). No unrelated
  platform behavior was changed or failing tests hidden.
- `npm ci --prefix web` succeeded. Existing `npm test --prefix web` ran:
  32/34 files and 274/326 tests passed. The unmodified codephrase tests see CRLF
  wordlist suffixes, and native interop tests try to spawn Windows `oracle`
  without `.exe`, causing ENOENT/timeouts. Browser engine E2E was not run;
  no browser source/protocol changes or browser-multi support were introduced.
- PASS: `sh -n croc-entrypoint.sh` and `docker compose -f compose.multi.yml config
  --quiet`. Docker daemon pipe was absent, so local image build/start/health
  remains unverified. A Linux operations CI job covers the runtime gate.
- Added `.github/workflows/multi-transport.yml`: Linux/Windows/macOS races and
  actual mixed E2E, existing lifecycle/resume regressions, plus Linux frozen
  compatibility, relay restart and container readiness. CI execution status
  must be checked on the pushed commit; adding YAML is not a green run.
- Not measured: real WAN, distinct physical LAN hosts, diverse NATs, IPv6-only
  routing, production certificate rotation or long-term relay load. Local
  private-TLS bootstrap is real; an end-to-end DERP-only/NAT-blocked file path
  was not established by this environment. No claim is made for those gates.

## Changed areas and next release steps

`src/croc/{multi,croc,multi_recovery,multi_checkpoint,multi_transport,
tailcat_negotiation,staged_transport,multi_progress}.go` integrate per-child
routes/recovery/telemetry. `src/tailcattransport/{config,endpoint_supported,
identity_offer_supported}.go` add explicit strict-TLS bootstrap and registration
retry. `src/tcp/{tcp,multi,options,connection_limits,multi_health}.go` own live
socket bounds and readiness. `src/cli`, `src/termui` expose the implemented API.
New focused tests, two bounded E2E scripts, private TLS fixture, measured reports,
workflow, Compose, Docker entrypoint/healthcheck, README and linked ops/security/
release documents complete this phase. Existing multi-only loops/typed error
handling were modernized to satisfy the repository's Go fix CI check.

Use the [fork release checklist](multi-release-checklist.md) and
[migration/rollback instructions](self-hosted-relay.md) before deployment. No
release was automatically tagged/published. The next separately authorized phase
can validate physical LAN/WAN/NAT/IPv6 and runtime container environments, using
these fixtures and measurements as a reproducible starting point.
