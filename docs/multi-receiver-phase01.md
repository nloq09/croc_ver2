# Phase 01: multi-receiver MVP

> Historical documentation for the multi-room implementation. Use [current group commands](mesh/README.md) for the current build.

Base: upstream `main`, `f4cfdc17e06ac8a5834e146666798170138c3391`, croc
11.6.4. Implementation branch: `feat/multi-receiver-mvp`. Module remains
`github.com/schollz/croc/v11`; no dependency or release version changes.

## Source survey and architecture

`src/cli/cli.go` uses the in-tree `internal/cli` parser. `send` collects a file
manifest with `GetFilesInfoWithExactExclusionsContext`, creates `croc.NewCtx`,
and calls `Client.Send`. Receive calls `NewCtx` / `Client.Receive`.
`src/croc/croc.go` maintains mutable per-client transfer state, prepares files,
performs pairwise PAKE through `src/pakekey`, exchanges metadata via
`src/message`, and opens separate data channels through `src/tcp` or Tailcat.
`src/comm` provides bounded framed reads and serialized writes. TCP relays
authenticate their relay password and pair a room's `first` and `second`
connections. This pairing is unchanged. Existing store functionality is a
separate HTTP encrypted-storage service, not a broadcast transport.

The new control-only parent registry allocates distinct random nonces. The
sender orchestrates separate clients using the existing file transport. Each
client has a private manifest (including hash buffers), file handles, PAKE
handshake, encryption keys, counters, and cancellation context. Parent-owned
zip/stdin temporary sources remain until all children stop. Files must remain
unchanged for the session duration. Data is sent independently to each receiver,
so sender bandwidth grows with the number of receivers.

## Protocol and security

1. `m1-` plus 32 cryptographically random bytes encoded as hex is the shared
   invitation. Only the user-facing ready message displays it; it is not sent
   verbatim to the relay. Custom invitations must use this format.
2. Before registering or joining, clients send the bounded first frame
   `croc-multi-capability-v1?`. Upgraded relays reply `croc-multi-v1` and close
   that probe connection. Old relays fail explicitly without fallback or
   receiving file data. This probe is advisory; parent creation additionally
   requires the existing relay password handshake and a version confirmation.
3. Parent ID is SHA-256 of `croc-multi-parent-v1/` plus the invitation. Creation
   uses the existing password-authenticated encrypted room request with reserved
   name `@multi-v1/create/ID/LIMIT`. After the usual encrypted admission `ok`,
   the owner receives the version confirmation and keeps its connection open.
4. Joining uses `@multi-v1/join/ID/1`. The registry atomically allocates a fresh
   random 32-byte nonce once, notifies the owner, and returns that nonce to the
   receiver. The relay sees allocation metadata, not transfer passwords or
   keys. The parent ID acts as an opaque admission capability; a malicious relay
   can exhaust allocation slots, just as it can disrupt ordinary transfers.
5. Both endpoints derive `HMAC-SHA256(invitation,
   "croc-multi-child-v1/" + nonce)`. The internal `mc1-NONCE-HMAC` code parses to
   a full SHA-256 room selector (not the legacy four-character selector) and
   that HMAC as the PAKE password. Distinct nonces produce independent rooms
   and passwords. The HMAC binds each allocation to its invitation. Fresh
   existing PAKE handshakes derive encryption keys for every child; no new data
   cipher or nonce scheme was added. Allocation nonces are public metadata,
   not authentication credentials. Knowing a nonce without the invitation does
   not authenticate a child. Clients must upgrade for the reserved `m1-` and
   `mc1-` formats; ordinary code formats retain the existing behavior.

No relay stores file plaintext or manifests. Data frame limits, metadata path
validation, PAKE confirmation, checksums and one-to-one reconnection internals
are reused. Parent control reads are capped at 128 bytes on the client and 32
bytes on the server; the existing encrypted room request is capped at 1024
bytes. There are at most 128 parents per relay listener, with at most five
lifetime child allocations each. Existing handshake/source/room admission
limits still apply. Allocation writes have a five-second deadline and there
is no unbounded event queue. Closed, expired, full, and unknown parents reject
joins. EOF, TTL and relay shutdown remove registry entries; client cancellation
closes all children and normal TCP room cleanup releases their connections.

The parent expires after 30 minutes; each child is limited to 10 minutes.
Failures consume slots and do not abort healthy siblings. The sender waits
for the configured total allocation budget, then reports an aggregate failure
count if any child failed. If fewer receivers join, Ctrl+C or TTL ends waiting.
Parent ownership is the live connection, not a reusable takeover token.

## Files

- `src/tcp/multi.go`, `multi_test.go`: capability probe, authenticated parent
  registry, bounded allocations, limits, legacy relay, and cleanup tests.
- `src/tcp/tcp.go`: dispatch reserved control requests and allowlisted errors.
- `src/codephrase/codephrase.go`: versioned internal child code parser.
- `src/croc/multi.go`, `multi_test.go`: invitation generation, derivation,
  isolated child orchestration, failed-PAKE isolation and SHA-256 test.
- `src/croc/croc.go`: suppress child invitations and defer shared temporary
  source cleanup to the parent.
- `src/cli/cli.go`, `multi_test.go`: opt-in flags, receive dispatch, validation.
- `scripts/multi_e2e.py`: real subprocess sender/receivers and self-hosted relay,
  timeouts, process cleanup, deterministic binary and small-file fixtures.
- `README.md`, this report: usage and validation.

## Reproduce validation

Executed on Windows amd64 with Go 1.27.3, Python 3.14 and GCC available for race
builds. From the repository root:

```sh
go test ./...
go test -race ./src/tcp ./src/croc ./src/cli -run TestMulti -count=1
go test ./src/store ./src/storeclient ./src/storecrypto ./src/cli -run 'Test.*Stor|TestMulti' -count=1
go build -o bin/croc.exe .
python scripts/multi_e2e.py --binary bin/croc.exe
go build -race -o bin/croc-race.exe .
python scripts/multi_e2e.py --binary bin/croc-race.exe
```

On Unix, change the binary output names if desired. Test script uses only
Python's standard library, ephemeral loopback ports and temporary directories.
It does not use public relays. Both normal and race binaries produced:

```text
PASS: 2 concurrent receiver(s), 13 files each, all SHA-256 match
PASS: 5 concurrent receiver(s), 13 files each, all SHA-256 match
PASS: 1 concurrent receiver(s), 13 files each, all SHA-256 match
SHA256 binary.bin 2b07811057df887086f06a67edc6ebf911de8b6741156e7a2eb1416a4b8b1b2e
```

`binary.bin` is `bytes(range(256)) * 16384` (4 MiB). Twelve small files are
`f'file {index}\n'.encode() * 37`, indices 0–11; the script prints their individual
SHA-256 hashes and checks every destination. Both E2E runs passed. Focused
`TestMulti` race tests and store regression tests passed. Multi tests additionally
cover sixth allocation rejection, wrong invitation, unique allocation nonces,
duplicate owner rejection, legacy capability response, cancellation, cleanup,
flag validation, and a receiver deliberately using the wrong child PAKE secret
while a healthy sibling successfully receives and verifies a file.

Full `go test ./...` was executed and does **not** pass on this environment.
Failures include Windows symlink privileges, POSIX permission expectations,
missing `/bin/bash` installer support, a release artifact expectation, a Unix
SSH message expectation on Windows, and rename of an open receive directory.
`TestWrongPassword` intermittently observes a Windows connection reset instead
of the expected text. Running `go test ./...` in a detached clean checkout of
the base commit reproduced the same failing test names in `src/cli`, `src/croc`,
`src/install`, and `src/utils`. No full-suite success is claimed. The TCP
password reset was intermittent in the earlier package run; the complete runs
passed `src/tcp` on both modified and base checkouts.

## Scope and next phase

No GUI, persistent resume, broadcast pipe, multicast transport, durable parent
recovery, global bandwidth scheduler, or public relay deployment. Stored
transfers keep their existing semantics. Multi requires a compatible sender,
receiver and self-hosted relay. Local discovery, strict DERP, text, QR, debug,
and quiet are rejected in multi mode. Debug/quiet are excluded because existing
client construction can change process-wide diagnostic behavior. Invitations
are intentionally longer than ordinary croc codes to protect the parent's
admission capability.

Next phase may add authenticated slot reclamation, durable parent/reconnect
state and an aggregate scheduler. Keep the versioned parent protocol and
independent per-child PAKE boundary; do not automatically enable new phases.
