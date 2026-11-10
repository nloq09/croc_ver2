# Client-owned receiver coordination on stock croc relays

The current CLI uses ordinary two-party croc relay rooms for `send --multi`,
`auto-transfer`, `mesh-control` and `mesh-transfer`. The relay does not allocate
receiver slots, maintain a cohort, authorize peers or schedule chunks. No
`@multi-v1` extension or capability probe is sent by these default CLI paths.
Sender and receiver clients must both use this updated build.

## Run without a separate relay process

Build with `go build -o bin/croc.exe .`. Remove old private-relay environment
overrides (`CROC_RELAY`, `CROC_PASS`) if present. On the sender:

```powershell
Remove-Item Env:CROC_SECRET -ErrorAction SilentlyContinue
.\bin\croc.exe auto-transfer --listen file.zip --receivers 3
```

Copy the printed `a1-...` invitation privately to each receiver:

```powershell
$env:CROC_SECRET = 'a1-PASTE_INVITATION'
.\bin\croc.exe auto-transfer --out received --seed
```

Omit `--seed` to decline uploads. For explicit native multi instead:

```powershell
# Sender prints an m1 invitation; receiver sets CROC_SECRET to that invitation.
.\bin\croc.exe send --multi --max-receivers 3 --multi-until 3 file.zip
# Each receiver, in its own existing output directory:
.\bin\croc.exe --out received
```

An explicit global `--relay host:port` still works with an ordinary stock relay.
Match the relay password at both endpoints. No sender-hosted relay is required.
For public routing, SHA256 of the original invitation selects an entry in the
protocol's ordered public relay pool. That address stays pinned across derived
control and file sessions. There is no silent relay switch or extra file probe.

## Coordination and security

The sender opens four ordinary lobby lanes derived from the invitation's parent
ID. Receivers randomly choose a lane. A client-side listener returns a random
32-byte allocation nonce and requires an acknowledgment before queuing it.
Lanes reopen for other receivers; failed connections use bounded exponential
backoff. The listener owns 1–20 slots, pending allocations expire after 45 seconds,
and at most 100 allocations are issued in one listener lifetime. Cancellation
closes and joins its workers.

Lobby messages are untrusted routing metadata visible to the relay. The nonce
is not an authentication credential. Each allocated session still derives its
own secret from the invitation and nonce and completes PAKE and key confirmation
before activation. Mesh retains source-signed, channel-bound grants and peer
tickets, explicit seed consent, revocation and per-chunk verification. A relay
or invitation holder can deny service; routing does not create per-user identity.

The authenticated automatic-transfer control channel carries explicit FAILED
and ABORT terminal messages, since a stock relay need not immediately propagate
a socket close. A receiver engine/integrity failure stops the group. Message
writes and overall session deadlines remain bounded; a complete network partition
can still require the configured deadline.

Existing chunk spreading, verified-response speed selection, peer timeout
fallback, upload budgets and SHA256 publication are unchanged. There is no
preload or separate probe transfer. Mesh data still traverses the selected relay;
this change does not implement direct mesh NAT traversal or guarantee faster
transfers. Ordinary one-to-one direct/relay selection retains its existing code.

## Limits and compatibility

Stock relay connection, per-IP and per-room admission limits still apply. Many
clients behind one public IP can exhaust these limits even for a small cohort.
This implementation does not raise public limits or bypass admission. A public
relay may be unavailable or refuse a session; explicit relay selection remains
available. Local high-concurrency tests raise the stock relay's configurable
per-source limit because every process shares localhost.

The old extended relay implementation and its Go API defaults remain for
historical compatibility. The hidden global `--client-relay=false` selects it for
manual native multi when explicitly requested; all participants must agree.
There is no automatic downgrade between the two coordination protocols. Older
phase reports describe the historical extended backend, not current defaults.

## Reproducible checks

```powershell
go test -race -timeout 90s ./src/relayrooms ./src/autotransfer ./src/cli ./src/meshcontrol -run 'Test(ClientRooms|ClientRelay|Auto|MeshControlFlag|MeshTransferFlag)'
go build -race -o bin/croc-auto.exe .
python -B scripts/stock_relay_e2e.py --binary bin/croc-auto.exe --output stock-relay.json
```

The script builds immutable pre-multi commit
`f4cfdc17e06ac8a5834e146666798170138c3391`, verifies that it has no
`src/tcp/multi.go`, and runs current clients against that executable. It covers
six automatic native/mesh cases (18 destination hashes and authenticated
receipts), plus manual native multi with resume and an ordinary one-to-one
regression. See [Windows race-client results](benchmarks/stock-relay-race-windows.json).

A separate opt-in, small live check is available as
`python -B scripts/public_relay_smoke.py --binary bin/croc.exe --output public.json`.
[Two-receiver native](benchmarks/public-stock-relay-windows.json) passed on a
public relay without `--relay` or a custom server. The
[three-receiver public mesh check](benchmarks/public-stock-mesh-windows.json)
failed at allocation with all endpoints on one host/IP. Its cause is not proven;
public mesh reliability is not established by the successful local tests.
Do not treat either single live check as a WAN throughput benchmark.
