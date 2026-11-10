# Verified peer chunk exchange v1

Current `mesh-transfer` uses client-owned allocation on stock croc relay rooms.
This phase report's relay-upgrade requirements describe the historical backend;
signed grants, peer tickets and chunk verification are retained. See
[current relay compatibility and limits](stock-relay.md).

Phase03 adds actual receiver-to-receiver file payload over phase02 authenticated
relay sessions. It is a separate opt-in `mesh-transfer` command, not an implicit
change to native `send`, receive, `send --multi`, `send --mesh` or `mesh-control`.
The MVP handles one regular file, at most1024 phase01 chunks /32MiB. It does not
add discovery infrastructure, direct/NAT traversal, persistent mesh recovery,
multi-file publication or source-independent completion.

## Audit and reused components

Base `8ce6059f950d3e54866ecab20688732557a04678`, branch
`feat/mesh-chunk-exchange-scheduler`, Go1.27.3, unchanged module/dependencies.
Audited `go.mod`, README, CLI, croc's mesh/multi/resume and native upload scheduler,
TCP scaled parent/two-party rooms, bounded Comm/message framing, native PAKE and
AES-GCM, phase01 manifest/verified chunks and receivefs publication, phase02
admission, signed offers and session lifecycle.

The existing native upload scheduler manages per-receiver upload rate permits.
It has no peer availability or download request ownership. New `ChunkScheduler`
provides that missing role; it does not copy native bandwidth shaping, PAKE,
resume, ciphers or TCP pairing. Source and peer DATA reuse phase02 sessions.

```mermaid
flowchart LR
 A[Sender A: authority, signed manifest, original verified store]
 R[Private native croc relay: opaque subrooms]
 B[Receiver B: temp store, verifies each chunk, seed opt-in]
 C[Receiver C: verifies before write, full SHA before publish]
 A -->|PAKE + encrypted manifest and DATA| R
 R --> B
 B -->|HAVE / REQUEST / encrypted DATA / ACK| R
 R --> C
 A -.->|bounded source fallback| C
```

## Negotiation and cryptographic binding

`m3-` plus256 random bits identifies an exchange invitation. Native file modes
reject it instead of interpreting it as a legacy code. Phase02 `m2-` control-only
invitations remain unchanged. `mesh-chunks-v1` must match both endpoints and is
signed into the admission grant and each peer ticket. No insecure downgrade or
public relay capability is assumed; an upgraded scaled self-host relay is needed.

After existing mutual SPAKE2 confirmation and signed admission, the original
sender sends bounded8KiB pages of its phase01 signed envelope. The receiver
verifies its signature, swarm and exact admission-pinned manifest digest before
creating a destination store. The signing key is anchored in that authenticated
sender channel, never a peer-supplied self-signed envelope or HAVE.

Control-only sessions retain the phase02 random-nonce/16KiB format. An explicitly
negotiated chunk session switches once, before workers start, to independent
HKDF payload keys derived from the existing directional PAKE keys, feature,
binding and confirmed channel ID. This separates random-nonce bootstrap keys
from counter-nonce payload keys. The native AES-GCM primitive is reused.
Each payload nonce is four zero bytes followed by the direction's monotonically
increasing uint64 sequence in big-endian order. Directional keys differ; fresh
PAKE/channel IDs make link/renewal keys differ. Counters never reset within a
session, and the existing10000-packet/direction ceiling prevents wrap. Receive
checks nonce counter, AEAD, encrypted channel binding and packet sequence.
Replay, reflection and cross-link ciphertext fail closed. No traffic key is
distributed to a third peer; sender-issued pair bootstrap secrets still feed
fresh endpoint PAKE.

## Chunk messages and verified storage

Strict JSON frames contain `version`, `swarm_id`, `manifest_digest`, `file_id`,
chunk index, exact offset/size and nonzero request ID where applicable.
Supported kinds: `BITFIELD`, `HAVE`, `REQUEST`, `DATA`, `CANCEL`, `NOT_FOUND`,
`ACK`, `REJECT`, `PING`. DATA is bounded to the exact phase01 chunk length
(32KiB or short tail); offsets are calculated only after checking index bounds.
Bitfields are compact and cannot set bits outside the authenticated manifest.
The inner frame limit is48KiB including base64; negotiated encrypted packet
plaintext is bounded to64KiB. Bootstrap is at most128KiB and16 pages. No path or
arbitrary request length is accepted from a seeder.

Receive decrypts and validates request ownership, then phase01
`VerifiedChunkSet.Accept` rehashes SHA256 before a synchronous offset write and
before publishing the verified bit. Only verified chunks may be advertised.
Serving requires live opt-in seed consent, a verified bit and a new SHA256 check
of the actual disk bytes. Known changed disk chunks are removed from advertised
availability and refused, not forwarded. Source bytes are also rehashed before
serving. A peer's claim that bytes are verified is not trusted evidence.

Native `receivefs.Root` contains all destination operations. Receive writes to
an exclusive random partial file. After all scheduler states and verified bits
complete, it rechecks every chunk, the full SHA256 and exact EOF, syncs the file,
then uses native atomic `PublishNew` without replacing an existing destination.
Failures clean up the owned partial file. A publication race preserves the file
that appeared at the destination. No multi-file atomicity or persisted resume
checkpoint is promised.

## Request scheduler, backpressure and lifecycle

States are `missing -> requested -> received -> verified`. Each request has a
unique counter, owner link, chunk and deadline. Source selection compares the
authenticated sender and peers using an EWMA of verified chunk response time,
normalized to 32KiB. The most recent sample contributes 25%; samples include
request queuing and transfer latency, so this is a local completion-time proxy,
not a separate NIC bandwidth or network RTT measurement. Queue depth and
consecutive failures increase the predicted cost. Only the winning verified
response trains the estimate; corrupt, cancelled and late DATA earn no credit.

New links get bounded real-chunk trials. An idle link can be tried again after
2s without requests, allowing improved links to recover. These trials use
requested file chunks and the existing per-link request window, with no new
synthetic probe files. A slow link can stay idle if its estimated response is
over 25% worse than waiting behind a faster source that also has that chunk.
Unique availability, grace, cooldown and bans still apply. Among eligible
chunks, trials precede rarity, estimated source cost and cyclic order; equal
costs prefer peers to preserve sender offload. Both legacy and large schedulers
use this policy. An independent start derived from
the authenticated sender channel avoids making every standalone receiver begin
at chunk zero. `auto-transfer` instead assigns evenly spaced cohort starts for
the requested file, without separate probe transfers. This is a soft ordering preference: it does
not reserve chunks, wait for another receiver, or prevent source fallback.
Source and peer chunk wire frames are unchanged. Large schedulers still scan at
most 512 candidates per pick (except the bounded last-two-chunk endgame), but
continue after admitted work instead of skipping a full window on each pick;
empty windows advance so sparse availability is eventually found.
The default initial peer-discovery
grace in the CLI is2s; the sender participates in speed selection after it.
Automatic transfers set this grace to zero. This is a bounded wait,
not a guarantee that every workload saves sender bytes.

Default per-peer window is2, configurable1–4. At most5 source/peer links exist
per endpoint, so at most20 requests can be outstanding (default10). Each link
has an8-frame outbound queue,8-frame inbound mailbox, two serving workers and
two serving transaction slots. Source control multiplexing has a separate
four-entry DATA queue, preserving bounded phase02 control mailboxes. Successful
send callbacks wait for the actual encrypted write, not just enqueue acceptance.
Backpressure closes the affected link; the scheduler reassigns its requests.

Requests time out after2s by default (100ms–10s). Slow peers receive a cooldown
so they cannot immediately reclaim the same missing chunk. NOT_FOUND clears
availability; a transient REJECT keeps it and applies a short cooldown. Each
chunk has an eight-attempt budget. Corrupt DATA is rejected before write and
the bad link is excluded from scheduling. Bounded recent-request tombstones
recognize delayed/duplicate DATA without double credit or overwrite.

Endgame permits at most two owners only for the last two missing chunks after
half a timeout. The first valid result cancels redundant requests. CANCEL stops
queued/in-progress serving tasks; expired serving slots are reclaimed. A DATA
write already underway can arrive late and is safely ignored. ACK is queued
before freeing a request window, preventing new requests from overtaking it.
Metrics are updated before scheduler completion is published.

Phase02 context cancellation, membership leases, peer ticket renewal, private
relay quotas and3s bounded writes remain active. Peer link renewal replaces only
that link's scheduler generation. Revoking seed closes peer links and disables
advertisements/serving immediately while the original source download continues.
The sender remains the admission authority; source/authority loss is not an
offline mesh completion feature. Peer packet rate is bounded to1024/s, burst32;
control-only message limits remain unchanged. File disk I/O is bounded in size;
hardware/filesystem stalls are not claimed to be interruptible network deadlines.

## Metrics and scope

Scheduler counters include `VerifiedSpeedSamples`, `SpeedProbes`,
`SenderRequests` and `PeerRequests`. `SpeedProbes` counts initial/idle real-chunk
trials; it does not represent extra synthetic files. `auto-transfer` also no
longer runs separate preflight engine probes.
No remote peer identities or per-channel timing material are emitted.

`bytes_from_sender` and `bytes_from_peers` count only newly verified unique file
payload. `data_payload_received` includes received DATA payload, including
duplicates/corruption; `payload_bytes_sent` counts payload after successful wire
send callbacks. Requests, ACKs, cancels, corrupt chunks, late DATA, missing chunks,
current/peak outstanding, timeouts and reassignments are separately exposed.
Transport role is supplied by the authenticated control adapter, not a peer's
self-reported origin field. Counters exclude JSON/base64, AEAD, TCP/IP and relay
overhead; payload savings are not a network-throughput or LAN/WAN claim.

The reproducible demo runs an actual no-seeding baseline with the same binary,
fixture and private relay configuration, then compares measured source payload
against measured mesh source payload. No metric is hardcoded to simulate B->C.
See [phase03 report and commands](phase-03.md) for measured evidence and limits.
