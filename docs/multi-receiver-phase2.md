# Phase 02: lifecycle and per-receiver progress

> Historical documentation for the multi-room implementation. Use [current group commands](mesh/README.md) for the current build.

Base: `9a20007733adc6f1e89443ace05056bb28429901` on
`feat/multi-receiver-mvp` / `origin/main`; implementation branch
`feat/session-lifecycle-progress`. Go module and release version are unchanged.

## Verified starting architecture

Phase 01's `SendMulti` creates a parent with a fixed allocation budget, reads
random child nonces, and runs a separate `Client.Send` per receiver. A child
retains the existing PAKE confirmation, encrypted `src/message` metadata and
`src/comm` data framing, regular-file/bundle data paths, filesystem path guards,
and independent file handles. The TCP registry originally wrote allocation
frames while holding its registry mutex. Each client could render a separate
progress bar and print peer addresses.

Phase 02 extends that same manager, TCP registry and transfer data path.
`SendMulti` remains a compatibility wrapper for the phase 01 finite-attempt API;
`SendMultiSession` configures the same manager for reusable slots and completion
policy. The CLI uses the lifecycle policy. No second transport, PAKE protocol,
resume mechanism, storage service or scheduler was introduced.

## Protocol and admission

- Existing v1 create/join requests remain supported. A lifecycle sender first
  probes `croc-multi-lifecycle-v1?` and requires `croc-multi-lifecycle-v1`.
  Registration is `@multi-v1/create2/PARENT/LIMIT`, followed by the existing
  password-authenticated admission and lifecycle version confirmation. Relays
  lacking this capability fail with an upgrade message; there is no downgrade.
- Receivers still use the v1 join operation and existing `m1-` invitation.
  Each child uses a fresh nonce and existing invitation-bound HMAC / PAKE room.
  The live owner can send bounded `active/NONCE` and `release/NONCE` commands.
  Unknown/replayed releases cannot affect a later child. Receivers cannot
  release another child: only the live owner connection accepts these commands.
- Active allocations are limited to `--max-receivers` (2–5). A parent allows
  at most 100 allocations and at most 20 allocations per source for its whole
  lifetime. Exceeding the concurrency limit reports full; exhausting admission
  budget reports a distinct error. Existing source/room rate limits and relay
  handshake limits remain active. Source addresses are internal admission keys,
  never progress/display identities.
- Parent control now has a bounded allocation queue and one writer. All network
  I/O occurs outside the registry mutex. Each parent has one bounded command
  reader; cancellation closes its connection and joins that reader. Frames are
  limited to 128 bytes and writes have five-second deadlines. Relay authentication
  has a ten-second client timeout; receiver admission is bounded to twenty seconds.
- The registry has at most 128 parents per listener. Unauthenticated allocations
  expire after 45s on the relay; the sender's shorter 20s PAKE timeout normally
  returns their slot first. Authenticated allocations live until owner release
  or parent expiration. Parent TTL is 30m. EOF/shutdown removes the parent and
  its maps; failed, completed, cancelled and disconnected children release their
  slot. Client child contexts cap each transfer at 10m.

The sender requires the peer PAKE feature `multi-sha256-v1` before exposing
metadata, and includes that feature in its authenticated manifest. Each regular
file gains an optional `ms256` SHA-256 field, computed once from the source before
parent readiness and copied into each child's private manifest. The receiver
hashes final destinations through the existing traversal-safe receive root,
including resumed/existing files, before sending a `TypeFinished` receipt with
the same feature marker. Missing receipt or checksum mismatch cannot produce
verified progress. Ordinary transfers omit this optional field and receipt.
Symlinks are rejected for lifecycle verification. Source files must remain stable;
changing a source after manifest hashing causes verification failure.

## Registry, states and events

Each receiver has separate random display IDs, a random display session ID,
logical size, counters, join/update/finish timestamps, reason and at most five
state transitions. Display IDs are unrelated to parent or child room secrets.
The manager's event loop owns the registry; each tracker mutex protects only
its own counters and transitions. Rendering never holds either registry or
networking locks.

Normal sequence: `pending -> authenticating -> waiting -> transferring`.
`waiting` means PAKE has authenticated the receiver and metadata/channel setup
may proceed. Actual successful data writes move it to `transferring`.
Any live state may finish as `completed`, `failed`, `disconnected`, or `cancelled`.
Empty or already-present files may complete without a data-write transition.
Terminal states are first-writer-wins and immutable, including complete/cancel
races. Reasons are fixed, non-sensitive messages; raw network errors and peer
identities are not rendered. Authentication failure/timeout is `failed`, abrupt
connection loss is `disconnected`, and an authenticated receiver cancellation
message is `cancelled`. An intentional receiver leave uses encrypted
`multi-cancel` / `multi-cancel-ack` control frames before closing data channels.
The sender reserves the cancellation outcome before acknowledging, preventing
a data-channel close from winning that classification race. It publishes the
terminal state after transfer workers join, retaining their final successful
write counters. Writes and waits
are bounded to 100ms; an unreachable sender falls back to local cleanup and
may observe a disconnect instead. These frames require the lifecycle feature.

Events: `ReceiverJoined`, `ReceiverProgress`, `ReceiverCompleted`,
`ReceiverDisconnected`, `ReceiverFailed`, and `ReceiverExpired` on history TTL.
The disconnect event also carries the
distinct `cancelled` state for an intentional leave. Joins and final results
are immediate; progress is coalesced at 250ms and idle speed resets to zero.
Terminal history is evicted after one minute. Retired upload counters remain
in a scalar aggregate. Expiry also removes the terminal's cached row.
The 100-allocation admission budget bounds registry
history even before eviction. The CLI renders at most ten recent rows.

## Counter definitions and presentation

- `sent`: original file payload bytes accepted by successful data-channel writes,
  excluding bundle gaps/metadata; it is not a prediction or a shared global bar.
- `verified`: zero until the final authenticated SHA-256 receipt; then the whole
  logical manifest size, including correctly resumed/skipped files. It can exceed
  newly sent bytes on resume. Cancellation never synthesizes 100% or verified bytes.
- `upload_total`: sum of successful **uncompressed data payload** writes across
  all children, including bundle framing, excluding AEAD/framing overhead and
  control traffic. It is not NIC bandwidth. Aborted transfer bytes remain counted.
- Speed: change in that receiver's upload payload over the actual sample interval.
  Percent uses logical sent bytes, capped at 100%; completed verified transfers
  display 100%, including resumed files.

Lifecycle children do not transparently reconnect after connection loss: the
slot is released so the receiver can join again with a fresh child nonce. This
avoids counting retry writes twice. Existing one-to-one retry behavior and
resumption of on-disk files are unchanged. No durable restart recovery was added.

`src/termui/multi.go` receives presentation rows only. TTY uses compact separate
rows fitted to the terminal width, retaining active receivers when pruning history;
plain output uses one line per event/sample. Existing per-child sender bars,
hashing output and transfer-direction addresses are suppressed without changing
process-global `os.Stderr`. Ordinary one-to-one progress remains unchanged.

## CLI and lifecycle policy

```sh
croc relay --host 0.0.0.0 --ports 9009,9010
croc --relay YOUR_RELAY:9009 send --multi --max-receivers 3 --multi-until 3 files/
croc --relay YOUR_RELAY:9009  # paste the shared invitation on each receiver
```

`--multi-until` defaults to zero: stay available until Ctrl+C or expiration,
regardless of individual completions. A positive value (1–20) stops after that
many verified successes; failed/cancelled allocations do not count. The manager
cancels any remaining children when the completion target is reached.
`--multi-duration` defaults to 30m and accepts positive durations up to 30m.
Expiration returns a deadline error; Ctrl+C follows the existing graceful
shutdown path. API `MultiConfig` additionally exposes shorter join/child/history
timeouts for embedding and deterministic tests. Debug, quiet, `--ask`, QR, text,
strict DERP and public/local discovery remain unsupported in this mode.

## Changed files

`src/tcp/multi.go` and `tcp.go`: lifecycle capability, bounded owner queue,
reusable slots, release/activate, timeouts and admission limits.
`src/croc/multi.go`: common orchestration and configurable policy.
`multi_progress.go`: independent state/counters/snapshots.
`multi_verify.go`: bounded, context-aware source/destination SHA-256 verification.
`croc.go`, `ctx.go`, `bundle.go`, `tailcat_negotiation.go`, `src/message/message.go`: authentication,
actual-write counters, authenticated receipts, cancellation reasons and feature
negotiation. `terminal_display.go`, `transfer_progress.go`: suppress child sender
rendering. `src/termui/multi.go`: renderer. `src/cli/cli.go`: policy flags and
event presentation. New lifecycle/state/verification/renderer tests, extended
TCP and CLI tests, both E2E scripts and README accompany the implementation.

## Validation and real output

Commands from the repository root, Windows amd64 / Go 1.27.3 / Python 3.14 / GCC:

```sh
go test ./... -timeout 3m
go test -race ./src/tcp ./src/croc ./src/cli ./src/termui -run 'TestMulti|TestBundleProgress' -count=1 -timeout 90s
go build -race -o bin/croc-phase2.exe .
python scripts/multi_lifecycle_e2e.py --binary bin/croc-phase2.exe
python scripts/multi_e2e.py --binary bin/croc-phase2.exe
```

The lifecycle script starts its own relay, throttles independent child uploads,
staggers B/C/D, kills C during payload transfer, then joins E while D is still
transferring. B/D/E finish with SHA-256 equality. Every process/wait has a timeout;
logs and invitations stay in temporary files and subprocesses are reaped.
Example rows copied from the actual race-binary demo (random IDs vary):

```text
receiver=a66d1f85 state=transferring progress=19.8% sent=1245184 verified=0 total=6296304 speed=4981417B/s upload_total=2359296
receiver=fa09285b state=disconnected progress=18.7% sent=1179648 verified=0 total=6296304 speed=1518689B/s upload_total=3538944
receiver=686c3702 state=completed progress=100.0% sent=6296304 verified=6296304 total=6296304 speed=472929B/s upload_total=19834336
receiver=60cd5971 state=completed progress=100.0% sent=6296304 verified=6296304 total=6296304 speed=612844B/s upload_total=20068560
PASS: staggered B/C/D, C disconnected, E joined during D; B/D/E SHA-256 match
SHA256 binary.bin e338caefa380bafe02a98dac6b2865a8c4783d80f5d813906abd01c250463d70
```

The source binary is `bytes(range(256)) * 24576` (6 MiB). Four small files contain
`f'lifecycle {index}\n'.encode() * 101`; all destination hashes are checked.
The compatibility E2E also passes 2, 5 and 1 receivers with 13 files each.
Focused race tests cover fake-clock transitions, terminal races, rendering,
independent cancellation, pending expiration/rejoin, no auto-exit after one
completion, session timeout, duplicate close, release replay, concurrency and
admission budgets, failed PAKE, old-peer rejection and tampered SHA-256.

Full `go test ./... -timeout 3m` was executed. It fails on the same Windows
baseline tests already reproduced on the clean upstream in phase 01: symlink
privileges in `src/croc`, POSIX permissions and the Unix SSH message expectation
in `src/cli`, `/bin/bash`/permissions/release-artifact assumptions in
`src/install`, and renaming an open directory in `src/utils`. All other packages
pass. No full-suite success is claimed. Focused race tests and both real E2Es
pass; the cancel/state race test is additionally repeated five times. No public
relay or release deployment is part of validation.

## Limits and next phase

Progress verifies whole transfers at completion, not individual chunks. Sender
bandwidth scales per receiver. Terminal history is in memory only. Completion
target stops other active children deliberately; use the default waiting policy
when all late joiners should remain eligible. A new invitation is needed after
the bounded allocation budget is exhausted. Source hashing adds one initial read
per file, and each successful receiver reads its final files again to verify.

Phase 03 can add durable session/restart recovery using this state/receipt
boundary. Phase 04 can add aggregate bandwidth scheduling. Neither is implemented
automatically here.
