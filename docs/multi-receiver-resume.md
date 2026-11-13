# Phase 03: independent resume and reconnect

> Historical documentation for the multi-room implementation. Use [current group commands](mesh/README.md) for the current build.

Base: `b297db1485a21d3627c9bc93ba0f632e52c403dc`, phase 02 on
`feat/session-lifecycle-progress` / `origin/main`. Implementation branch:
`feat/independent-resume-reconnect`. Module remains `github.com/schollz/croc/v11`,
Go 1.27.3; no new dependency or release-version change.

## Audit and reused APIs

- `Client.transferWithReconnect`, `resetForReconnectAttempt`,
  `canRetryTransfer`, `reconnectBackoff`: native one-to-one reconnection resets
  one mutable client, negotiates `NextReconnectRoom`, reruns PAKE and reoffers
  metadata. Phase 02 deliberately disables this retry inside lifecycle children.
- `preflightReceiveFile`, `recipientInitializeFile`, `recipientGetFileReady`:
  existing-file checks, opening files through `receivefs.Root`, installing chunk
  ranges and sending the encrypted `RemoteFileRequest`.
- `utils.MissingChunks`: the legacy scanner identifies zero regions, rather
  than authenticating chunks. It cannot prove existing bytes match the source.
  It remains unchanged for ordinary transfers; recovery replaces only the
  multi-resume planning decision with authenticated block hashes.
- `utils.ChunkRangesCount`, `ChunkRangesBytes`, `ChunkRangesContain` and
  `requestedChunkQueue`: existing wire range format and bounded, lazy work
  scheduling. No new data transport, broadcast connection or chunk scheduler.
- `sendData` / `receiveData`: native per-client ReadAt/WriteAt, AEAD frames,
  data-channel bounds, transfer cancellation and worker cleanup are reused.
- `receivefs.Root`: native containment, symlink rejection and publication helpers
  remain the filesystem boundary for data files and checkpoints.
- Phase 01 `JoinMulti` / fresh nonce / `multiChildCode`: each retry gets a new
  child room and fresh PAKE keys. The outer receive loop reuses native backoff
  with jitter rather than sharing/resetting a live client across receivers.

Native next-room state is not a restart credential: it lives in the old client
and the original zero-region scanner is not authenticated evidence. A small
recovery identity handshake and block-hash metadata were therefore necessary.
Transport, frame encryption and requested-range encoding remain native.

## Opt-in and protocol

`send --multi --multi-resume` enables phase 03. Without the new flag, phase 02
lifecycle semantics remain. Both endpoints negotiate PAKE feature
`multi-resume-v1`; an incompatible receiver is rejected before file metadata,
with an upgrade reason in sender progress. The relay needs only phase 02's
lifecycle capability: it forwards encrypted recovery messages and has no token
registry or checkpoint data. Old relays fail the existing capability check.

After PAKE key confirmation, before any file manifest:

1. Receiver sends encrypted `multi-recovery-request`. A recovering client sends
   only an opaque lookup `SHA256(SHA256(token))` and a fresh 32-byte challenge,
   never its raw token or verifier. No receiver ID supplied by a peer is authority.
2. Sender returns `multi-recovery-challenge`: a fresh server nonce and a
   server-role HMAC under `SHA256(token)`, bound to both nonces, the pinned manifest
   and the current PAKE channel key. Receiver verifies the enrolled sender before
   returning a distinct client-role HMAC in `multi-recovery-proof`. This prevents
   a peer that merely knows the group invitation from collecting recovery
   credentials, reflecting proofs or relaying them between fresh PAKE channels.
   Pending proofs have a five-second timeout and acquire no identity lease.
3. After valid client proof, the bounded registry acquires an exclusive lease,
   rehashes the full source files against the original SHA-256 identities, and
   binds this child to the registry's random receiver ID.
4. Sender returns encrypted `multi-recovery-grant`: receiver ID, manifest
   identity, parent expiry and attempt generation. A raw random token is included
   **only on initial enrollment**, which trusts the invitation as native croc does;
   resumed grants omit it and the receiver retains its already-held secret.
   The receiver atomically saves
   the encrypted grant before accepting file metadata or writing file payload.
5. Authenticated metadata includes optional `mrc`: concatenated SHA-256 digests
   for fixed 1 MiB blocks, alongside phase 02's whole-file `ms256`. The grant
   pins normalized file paths, sizes, full hashes, block hashes and empty-folder
   paths. A mismatched manifest is rejected before file preflight.
6. Receiver reads existing destination blocks through the native receive root.
   Only matching blocks are skipped. Missing/unverified blocks are represented
   by the existing `[nativeChunkSize, offset, count, ...]` ranges and sent through
   the original 32 KiB data scheduler. Unaligned, overlapping, oversized or
   duplicate incoming ranges/frames are rejected in recovery mode.
7. The phase 02 final authenticated SHA-256 receipt still gates completion.

Recovery messages require an established end-to-end key, not just relay password
authentication. Errors use allowlisted reason codes, never echo token values.
The relay sees the usual opaque child allocations and encrypted peer traffic,
not plaintext payload, recovery credentials or verified bitmaps.

## Identity, replay, quota and isolation

Tokens are random 256-bit secrets; the sender stores a one-way verifier and its
separate hashed lookup, rather than the raw token, in memory. The verifier is
secret authentication material and is never sent to peers or persisted.
A registry instance is scoped to one parent and immutable manifest.
Only a token issued over that parent's authenticated child channel can recover
its random receiver identity. A receiver's token cannot select another ID or
cross another parent's registry. As bearer credentials, checkpoint plus invitation
must remain private; copying both transfers recovery authority for that receiver.

An identity has one active lease. Duplicate reconnects fail without touching the
current client's counters, connections or lease. Releases include the attempt
generation, so a late/double close cannot release a newer lease. Completed tokens
are revoked; unknown, expired, exhausted and busy credentials are rejected without
silently becoming a new receiver. New anonymous joins are still allowed when quota
remains, as in phase 02.

An identity can acquire five leases total, including its first transfer. Idle
recovery expires two minutes after disconnect, capped by the parent deadline.
Registry memory is bounded to 100 records and the relay's existing lifetime
allocation budgets still apply: 100 per parent and 20 per source IP, including
reconnect allocations. New joins/retries remain within 2–5 concurrent child
clients, native per-client worker limits, 20s authentication timeout and 10m
child timeout. Receiver retries use exponential backoff plus random jitter,
at most five attempts per invocation and a two-minute retry deadline.

On successful recovery, an admission's temporary display ID is replaced only
after authenticated token validation. The stable receiver ID is reused with a
new tracker/attempt; prior upload counters move to the parent's scalar aggregate.
The old terminal snapshot is not mutated into a live client. B/C reconnects never
reset D's client, crypto state, ranges or counters. Completed/failed children still
return their concurrent slot. Parent stop/expiry closes the registry with the
sender; no persistence across sender restart is promised.

## Checkpoint format and crash safety

Each output root has `.croc-resume/<parent-hash>.checkpoint`. Its version-1 JSON
payload contains parent/receiver/manifest identity, recovery token, expiry,
timestamp, metadata acceptance and per-file content hash, size, write consent and
verified block bitmap. It is **entirely encrypted** with AES-256-GCM, using a key derived
from the high-entropy invitation via a distinct HMAC domain. The key and
invitation are not written to disk. Every update uses a fresh random nonce;
parent identity is authenticated as AAD. The filesystem and invitation protect
the receiver's recovery credentials; no OS keychain integration is claimed.

Bitmap updates are coalesced to at most one per 500ms during payload transfer,
with forced writes for initial grant, first metadata acceptance, first write
authorization for each file and attempt cleanup. Per-file authorization is durable
before any payload write, so a crash cannot turn a declined repair into consent.
A random exclusive 0600 temporary file is written, synced and closed, then
renamed through the existing receive root. Directory creation requests 0700;
Windows ACL inheritance still governs access there. Ciphertext reads are capped
at the 8 MiB payload limit plus AEAD overhead. Checkpoint paths never come from
peer-supplied recovery strings. Network metadata cannot write `.croc-resume` or
portable Windows short-name aliases in multi mode.

Restart reads only the committed checkpoint, never a temporary draft. A truncated,
unauthenticated, unsupported or missing checkpoint becomes a new identity after
PAKE; existing disk bytes still require fresh block-hash checks. A valid expired
checkpoint is refused explicitly. Saved bitmaps are hints/reporting state, never
proof: every candidate block is rehashed against the new authenticated manifest.
Changed disk bytes are requested again, even if the old bitmap called them valid.
Changing source bytes is rejected using full SHA-256, including same-size,
same-mtime changes. Original source manifests must stay stable.

Verified native writes are tracked per 1 MiB block. Only after all requested
32 KiB subchunks settle and the block's disk SHA-256 matches is its bitmap bit
set. Duplicate or unrequested frames cannot overwrite a previously verified block.
On success the checkpoint is removed and the sender revokes the token. Partial
files retain the native destination names/preallocated sizes and are not declared
complete until whole-file verification; Explorer size alone is not completion.
Files whose size is inconsistent with the manifest are conservatively re-requested.

Abandoned encrypted drafts and expired checkpoints are ignored for recovery.
On later receives, bounded cleanup scans at most 1024 private-directory entries,
removing only app-shaped regular checkpoint/temp names older than one hour
(twice the maximum parent lifetime). It does not recurse or remove payload files.

## CLI

```sh
croc relay --host 0.0.0.0 --ports 9009,9010
croc --relay YOUR_RELAY:9009 send --multi --multi-resume --max-receivers 3 --multi-until 3 large-file.zip

# Create a different directory for each receiver. Paste the same invitation.
croc --relay YOUR_RELAY:9009 --out receive-C
# After restarting C, use THAT SAME directory and invitation again.
croc --relay YOUR_RELAY:9009 --out receive-C
```

Do not put recovery tokens in arguments or environment variables: the client
loads them automatically from the encrypted checkpoint. Keep the sender running.
An accepted manifest's consent is cached only for the same authenticated identity
and manifest, so auto reconnect does not ask again. Existing-file overwrite
consent is saved separately for each path and content identity; accepting metadata
or declining a repair never authorizes that file on a later restart. `--yes` retains its usual
noninteractive use. `--multi-until` counts verified completions; retries of one
identity do not count as extra receivers. Use default waiting policy when late
joiners should remain eligible. Stdout, rename, symlinks and special files are
not supported for this mode. Checkpoint loss changes the receiver identity,
but does not permit skipping unverified disk data.

## Validation and actual output

Windows amd64, Go 1.27.3, Python 3.14, GCC/race support. Run from repo root:

```sh
go test ./... -timeout 3m
go test -race ./src/croc ./src/tcp ./src/cli ./src/termui -run 'TestMulti|TestBundleProgress' -count=1 -timeout 90s
go test -race ./src/croc -run 'TestReconnect|TestRequestedChunkQueueHonorsResumeRanges|TestMulti' -count=1 -timeout 120s
go vet ./src/croc ./src/cli ./src/tcp ./src/termui ./src/message
go build -race -o bin/croc-phase3.exe .
python scripts/multi_resume_e2e.py --binary bin/croc-phase3.exe
python scripts/multi_e2e.py --binary bin/croc-phase3.exe --resume
python scripts/multi_lifecycle_e2e.py --binary bin/croc-phase3.exe
python scripts/multi_e2e.py --binary bin/croc-phase3.exe
```

The resume script starts a private loopback relay and control proxies for B/C.
Both are cut at 40–70%; B is cut again, C is killed and restarted from disk.
B/C keep stable IDs and reach attempt 3; D completes on attempt 1. It also tests
a concurrent duplicate checkpoint/token, 24 small files, zero-byte file, empty
folder and a 100%-present receiver uploading no payload. B receives only one
interactive acceptance answer, testing cached consent through reconnects.
All subprocesses, proxy sockets and proxy workers are reaped with deadlines.

Recorded output (IDs vary by run):

```text
FILE_HANDLES sender before=9 after=10 (transient allowance=2)
ALL_HANDLES sender before=194 after=291 (includes cached Go runtime Events)
RESUMED receiver=7576775d attempt=3 sent=4217534 recovered=12582912 verified=16800446 total=16800446
RESUMED receiver=c4217443 attempt=3 sent=7363262 recovered=9437184 verified=16800446 total=16800446
PASS: B/C alternate outages, C process restart, stable identities, D uninterrupted; SHA-256 match
PASS: duplicate token rejected; 0/100%, 24 small files, zero-byte file and empty folder
SHA256 payload.bin c788c5cecb7945bb055fda77108c62e99a2827dd8806132c4302544e4967f4fa
```

The 16 MiB fixture is `hashlib.shake_256(b'croc-resume-fixture-v1').digest(16 << 20)`.
Each last attempt transmits exactly `total - recovered`. `recovered` represents
source-matching blocks already on disk; `sent` is payload in the current attempt;
`verified` includes recovered bytes and becomes the full manifest size only on
final SHA-256 receipt. Total upload still counts every attempt, including partial
unverified blocks. Whole 1 MiB blocks, rather than arbitrary partial-block tails,
are the recovery granularity. No aggregate bandwidth scheduler was added.

The Windows resource check samples only File-type objects (files and sockets) in
the owned sender process, allowing two transient handles. Total process handles
also include cached Go runtime Events/threads and are reported but are not an FD
leak test. A goroutine cleanup integration test and 30 checkpoint-root open/close
cycles also run. Fake-clock tests cover expiry, concurrent lease rejection,
cross-parent/wrong tokens, fake recovery sender, channel/role/manifest-bound proofs,
completed-token replay, stale-generation release and
retry budgets. Checkpoint tests cover interrupted drafts, ciphertext corruption,
missing/expired files, reserved paths, zero size, bitmap tampering, exact ranges
and accepted/declined overwrite consent across process restarts.
Live relay tests reject changed sources with spoofed original mtime and reject
recovery after sender shutdown without changing the destination.

Focused/race tests, native one-to-one reconnect regression, store regression and
the real E2Es pass. Full `go test ./...` was executed and retains the same Windows
baseline failures recorded in phases 01–02: symlink privileges (`src/croc`), POSIX
permissions / Unix SSH message expectation (`src/cli`), installer `/bin/bash` /
permissions / release-artifact assumptions (`src/install`), and rename of an open
directory (`src/utils`). No full-suite success is claimed.

## Changed files and remaining limits

New `multi_recovery.go`, `multi_checkpoint.go`, `multi_resume_test.go` implement
the credential registry, source identity, encrypted checkpoint and verification.
`multi.go` extends the existing manager and receive loop; `multi_progress.go`
preserves identity/attempt upload accounting. `croc.go`, `receive_preflight.go`,
`bundle.go`, `tailcat_negotiation.go`, and `src/message/message.go` gate metadata,
negotiate the feature and reuse native per-file chunk transport. `src/cli` and
`src/termui` add the opt-in flag and recovery counters. E2E scripts and README
document the runnable behavior. Relay transport code is unchanged.

Source hashing is a full read at readiness and before each recovery grant; slow,
large sources can exhaust the recovery window. Source metadata is capped at
10000 entries / 128K block hashes (128 GiB total payload); chunk hashes occupy at
most 4 MiB before JSON encoding. Bundling is disabled only for negotiated recovery,
so original-file ranges keep their identities. Receiver root / filesystem mutation
during a transfer is caught by final verification, not made transactional.
The receive directory should not be modified by another process during transfer.

There is no recovery across sender restart, durable relay state, delta sync,
multicast optimization or new global scheduler. New source versions require a
new invitation. Phase 04 may build scheduling on these stable identities; it is
not implemented automatically here.
