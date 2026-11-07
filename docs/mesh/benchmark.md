# Measured experimental mesh benchmarks

The implementation is an experimental private-relay mesh, not a WAN or general
production throughput guarantee. Results below are actual processes and bytes,
not modeled egress counters. All reported successful samples verify full SHA256.

## Environment, workload and interpretation

Local host: Windows11 build26200, Intel Core i9-11950H@2.60GHz,
16 logical CPUs,34,065,952,768 usable physical-memory bytes, Go1.27.3 amd64,
Python3.14.2. Cases run sequentially, with OS/desktop services still present.
The harness starts a private two-port relay and independent sender/receiver
processes. Transparent primary-port TCP meters and optional relay accepted-socket
counters are enabled. This instrumentation can affect wall/CPU results and
disable native socket-copy fast paths; direct UDP data bypasses the TCP meters.
Do not extrapolate loopback timings to real LAN/WAN capacity.

The100MB fixture is exactly100,000,000 bytes, SHA256
`0c44c1786a119583d0048f1a76ee91e9250642161f5a32b6f947b9c61b7bdc27`.
It is a deterministic1MiB SHAKE block repeated/truncated to length. Compression
is disabled in native modes; mesh does not compress.100MB/1GB use decimal units;
the explicit32MiB/s payload rate is33,554,432 bytes/s.

Modes are actual native one-to-one, native Multi over relay, native Multi with
asserted `tailcat-direct` completion paths, m4 independent transfers without
seeding (`mesh_baseline`), and m4 with consented seeding (`mesh`). The same file,
destination independence and upload limit are used. The single-reference mode
uses the existing legacy throttle with its larger burst; it is not a like-for-
like comparison of the multi governor's64KiB burst. Native multi payload bytes
come from successful-write counters; native single's count is the exact verified
fresh workload length, explicitly labeled in raw output.

Except the separately labeled cold-start profile, B finishes before remaining
receivers join. Its startup/transfer is included in total wall time. This is a
favorable seeding condition, applied to every mode. Mesh receivers consent to
upload at the configured per-process ceiling; native/m4-no-seed baselines do
not relay file chunks. Capacity20 means20 recipients total, including the first
recipient; it is not a claim of20 simultaneous cold downloads in this schedule.

Every configuration has3 repetitions. Median is a descriptive middle sample;
p95 uses nearest rank and, with3 samples, equals the maximum. This is not a
stable tail-latency estimate or a confidence interval. Fixture hashes, binary
SHA256, base revision/dirty-candidate status, host/version/profile and raw
individual times remain in JSON; flat numeric fields also have CSV copies.

## 100MB results

[Raw JSON](benchmarks/windows-100MB.json), [CSV](benchmarks/windows-100MB.csv):
51 successful samples,0 observed failures;3 native-single references plus
4 modes ×4 recipient counts ×3 repetitions. All51 full checksums match.

- 2 receivers: native relay median7.146s, native direct14.531s, mesh19.929s.
  Mesh median sender payload128,540,928 versus200,000,000 bytes:35.73% less.
- 5 receivers: native relay16.060s, native direct23.501s, mesh19.597s.
  Mesh sender168,796,928 versus500,000,000 bytes:66.24% less.
- 10 receivers: native relay31.161s, native direct39.456s, mesh26.194s.
  Mesh sender265,340,416 versus1,000,000,000 bytes:73.47% less.
- 20 receivers: native relay61.358s, native direct69.585s, mesh34.984s.
  Mesh sender451,374,336 versus2,000,000,000 bytes:77.43% less.

Thus payload offload exists in the measured favorable topology. Mesh is slower
than native relay at2/5 recipients here, despite fewer sender bytes, and faster
at10/20. JSON/base64/crypto, extra peer control, discovery/grace, startup and
CPU can outweigh a smaller source upload. Native direct's initialization is
included; these numbers do not say its steady-state data path is slower.

The independent m4/no-seed median walls were29.079/34.524/49.202/77.886s for
2/5/10/20. Its same-protocol comparison isolates offload from native's more
compact binary data format. Sender primary-proxy TCP bytes in m4 are complete
for all its source channels. At20 recipients they fell from2,719,286,068 to
619,076,559 bytes, a77.23% reduction including source protocol overhead.

**Sender savings do not imply relay savings.** At20 recipients, median relay
TCP ingress increased from2,002,909,809 bytes in native relay to2,848,381,342
in mesh, about42% more. Every mesh peer byte still traverses the relay, and
base64/JSON/control/duplicates add overhead. Native direct carries its data via
UDP outside the relay. A relay-only mesh can ease the original sender's uplink
while increasing backend relay work. Do not advertise lower relay/NIC bills
from the sender-payload percentage.

At20 recipients, median measured source CPU was17.297 CPU-seconds for mesh,
versus21.328 for native relay. Mesh source sampled peak RSS was81,268,736 bytes.
The sum of individual process RSS peaks was1,654,816,768 bytes; that is a
conservative sum, not an instantaneous whole-host memory peak. Raw rows contain
each child/relay resource peak, handles, CPU, relay traffic, retries/timeouts,
hash failures and recipient goodput. The20-recipient mesh Jain completed-goodput
index was about0.991, but this includes different arrival/startup periods and
is not a steady-state link-fairness proof.

## Constrained upstream and large-file validation

[Constrained100MB JSON](benchmarks/windows-constrained-100MB.json),
[CSV](benchmarks/windows-constrained-100MB.csv):5 recipients,3 samples each of
native relay and mesh, with a4MiB/s sender/per-seeder payload cap. Native relay
median was120.364s versus51.459s mesh. Median sender payload fell from500,000,000
to171,082,752 bytes,65.78% less; all6 full SHA256 checks passed. This explicitly
measures the favorable sender-uplink bottleneck rather than inferring speed
from the smaller4MiB fixtures.

[1GB JSON](benchmarks/windows-1GB.json), [CSV](benchmarks/windows-1GB.csv):
exactly1,000,000,000 bytes,2 recipients,3 samples each of native relay and mesh.
SHA256 `8f62ee0dc6d116ef8e2937c89aa327f1d3fd4a5ddb92aef9064d48cee8d74527`
matches every destination. Native relay median67.204s versus200.148s mesh
(mesh maximum/p95 of these3 samples215.813s). Sender payload falls from
2,000,000,000 to1,484,212,736 bytes,25.79% less, while relay TCP ingress rises
from2,002,777,157 to2,818,405,505 bytes. Median source CPU is18.719 versus47.641
CPU-seconds; sampled source peak RSS is26,963,968 versus48,414,720 bytes.
All6 samples finish with zero observed retries, timeouts or hash failures.
Mesh is substantially slower in this measured1GB/two-recipient workload despite
offloading some source bytes. The1GB experiment is limited to2 recipients to
bound local runtime and I/O; it is not the full2/5/10/20 × all-modes matrix or
an actual2GiB transfer validation. The20-recipient matrix uses100MB instead.

## Delay, asymmetry, churn and small files

[Profile JSON](benchmarks/windows-profiles.json),
[CSV](benchmarks/windows-profiles.csv):5 recipients,4MiB,3 samples per mode/profile.
The comparison is matched m4/no-seed versus m4/seed, not a renamed native direct
path. The constrained profile applies a4MiB/s payload ceiling per process.
Stream delay adds15ms to each proxy read/forward operation; its granularity
depends on TCP reads and is deliberately not described as physical RTT or IP
packet loss. Both m4 modes carry all their data on the measured primary channels.
Native uses additional data ports, so the harness rejects native/external-relay
or native/stream-delay combinations rather than present a misleading comparison.

- Constrained: medians9.409s no-seed versus5.958s mesh,69.06% sender payload offload.
- Stream delay:24.339s versus17.937s,55.63% offload.
- Asymmetric seeders (alternating256KiB/s caps):5.166s versus5.835s,43.13%
  offload. Mesh is slower here; weak peers and extra control can hurt latency.
- Seeder B killed after real peer DATA:5.186s versus4.677s. Every mesh repetition
  proves the kill occurred and all recipients still finish with valid hashes.
- Cold start without a completed preload:2.953s versus2.673s,58.91% offload in
  this particular5-recipient run. Cold-start permits zero offload; it is not an
  assertion that every possible concurrent topology will share useful chunks.

[Small-file JSON](benchmarks/windows-small.json),
[CSV](benchmarks/windows-small.csv):128 files ×16KiB are put in one deterministic
ZIP_STORED file,2,110,742 bytes including archive headers. The same archive is
transferred in every mode and every member's SHA256 is checked. This is a
single-file adapter, not native directory/multi-file mesh. Archive SHA256:
`e3a2037b0706b77fc962b07ee2c5e9274614908d2e636fea81234c456f90c461`.
At5 recipients, native relay median0.706s, direct8.602s, no-seed4.915s and mesh
3.128s. Sender payload falls80% with mesh, but native relay finishes much faster
for this small workload. Startup/grace dominates; do not extrapolate its speed.

The [A/B/C/D demo](benchmarks/windows-demo.json) separately asserts actual peer
DATA and complete hashes. In its recorded run B uploads6,193,152 payload bytes;
C and D each receive all4,194,304 file bytes from authenticated peers, while A
uploads just one4MiB copy. B's upload count includes successful application
writes and may include duplicates. [Three scheduler microbenchmarks per size](benchmarks/windows-scheduler.txt)
exercise3,200/32,768/65,536 chunk metadata; allocation/time are measured, not a
substitute for process/network measurements.

## Metric scopes

- Wall starts before launching the sender and ends when all recipients report
  completion. It includes startup/initial B and excludes later external checksum
  verification, meter settling and cleanup. The CLI's own full SHA check is included.
- Payload counts successful file DATA writes, including any retransmitted app
  chunks. Unique verified bytes and recovered disk bytes are distinct.
- Native `sender_framed_ciphertext_bytes` measures native data frames; mesh's
  session counter also includes bootstrap/control. They are not identical scopes,
  so cross-format wire-savings percentages are not calculated from those fields.
- `sender_primary_proxy_tcp_up_bytes` is complete source traffic for mesh.
  It omits native additional-port data and is not called native total wire bytes.
- Built-in relay read/write counters cover actual accepted sockets on both
  ports, including relay handshakes, ciphertext/control and partial writes.
  External Docker mesh runs instead meter all primary mesh channels. Neither
  includes Ethernet/IP/TCP/UDP headers or kernel retransmitted packets.
- CPU is sampled child-process cumulative time; the Python meter/harness and
  unrelated OS services are excluded. RSS/handle peaks are sampled, and a sum
  of per-process peaks is not a simultaneous system peak or filesystem-cache size.
- Mesh `settled_max_goroutines` is a count from settled source/recipient status,
  not a measured peak. Native `peak_observed_goroutines` scans source samples.
  They must not be compared as identical peak statistics. Resource cleanup is
  also covered by repeated real cancel/join tests, independent of these counters.
- Recipient goodput is bytes divided by elapsed time since that process starts.
  Jain's index uses those completed-goodput values. Arrival schedules and startup
  affect it; raw per-recipient durations/goodput remain available.

Savings are `1 - median(mesh_sender_payload)/median(matched_baseline_sender_payload)`
for identical sizes/counts/profiles. Relay/header overhead is not silently counted
as payload savings. Medians compare independent repetitions, not paired per-chunk
timestamps. No universal speed or offload percentage is promised.

## Copyable measurements and isolated loss lab

```powershell
go build -o bin/croc-mesh05.exe .
go build -o bin/transport-fixture.exe ./scripts/transport-fixture
python -B scripts/mesh_benchmark.py --binary bin/croc-mesh05.exe --fixture bin/transport-fixture.exe --counts 2,5,10,20 --sizes 100000000 --modes single,native_relay,native_direct,mesh_baseline,mesh --repeats 3 --timeout 600 --output benchmark-100MB.json
python -B scripts/mesh_benchmark.py --binary bin/croc-mesh05.exe --counts 5 --sizes 4194304 --modes mesh_baseline,mesh --profiles constrained,stream-delay,asymmetric,churn,cold-start --repeats 3 --timeout 180 --output benchmark-profiles.json
python -B scripts/mesh_benchmark.py --binary bin/croc-mesh05.exe --fixture bin/transport-fixture.exe --counts 5 --sizes small --modes single,native_relay,native_direct,mesh_baseline,mesh --repeats 3 --timeout 180 --output benchmark-small.json
python -B scripts/mesh_benchmark.py --binary bin/croc-mesh05.exe --counts 5 --sizes 100000000 --modes native_relay,mesh --profiles constrained --repeats 3 --timeout 600 --output benchmark-constrained-100MB.json
python -B scripts/mesh_benchmark.py --binary bin/croc-mesh05.exe --counts 2 --sizes 1000000000 --modes native_relay,mesh --repeats 3 --timeout 900 --output benchmark-1GB.json
```

Linux Docker lab, after creating a private relay password file and selecting a
report directory writable by your UID:

```sh
export CROC_RELAY_PASSWORD_FILE=/private/path/relay-password
export MESH_BENCH_REPORT_DIR="$PWD/netem-results"
export MESH_BENCH_UID="$(id -u)" MESH_BENCH_GID="$(id -g)"
export MESH_BENCH_REVISION="$(git rev-parse HEAD)"
mkdir -p "$MESH_BENCH_REPORT_DIR"
docker compose -f compose.mesh.yml build
export MESH_LAB_DELAY=25ms MESH_LAB_LOSS=1%
docker compose -f compose.mesh-netem.yml build
docker compose -f compose.mesh-netem.yml up -d --wait relay
docker compose -f compose.mesh-netem.yml run --rm --no-deps benchmark
docker compose -f compose.mesh-netem.yml exec -T relay tc -s qdisc show dev eth0 > "$MESH_BENCH_REPORT_DIR/qdisc.txt"
docker compose -f compose.mesh-netem.yml down
# Repeat in a separate report directory with MESH_LAB_LOSS=5%.
```

The only NET_ADMIN grant is in the isolated lab relay namespace, without public
ports or host networking. Relay-egress delay25ms means a nominal50ms pair
request/response traversal, not a measured physical WAN RTT.1%/5% loss is genuine
kernel netem; TCP retransmits transparently and every successful sample must
still match SHA256. `qdisc.txt` preserves actual kernel drop/queue counters.
The Linux engine later became available locally, so both profiles were actually
run on Docker Desktop29.8.2/WSL2 kernel6.18.54.1,16 logical CPUs and
16,624,013,312 VM memory bytes. The benchmark container is limited to2GiB and
the relay to512MiB. These are separate Linux/container measurements from the
Windows process matrix, not a measured physical WAN.

- Configured1% loss: no-seed median22.144s versus17.328s mesh; sender payload
  8,388,608 versus6,094,848 bytes (27.34% offload).
- Configured5% loss:45.875s versus35.696s; sender payload8,388,608 versus
  6,029,312 bytes (28.13% offload).

Each profile uses2 recipients,4MiB and3 repetitions of each mode:12 successful
samples total, all SHA256
`e0173f30fa807195ce87d76b22d74bd673ebe50808c588ce0af0eec219d17bc1`.
See [1% JSON](benchmarks/docker-netem-1/netem.json),
[CSV](benchmarks/docker-netem-1/netem.csv),
[kernel counters](benchmarks/docker-netem-1/qdisc.txt) and
[5% JSON](benchmarks/docker-netem-5/netem.json),
[CSV](benchmarks/docker-netem-5/netem.csv),
[kernel counters](benchmarks/docker-netem-5/qdisc.txt).
Kernel counters record271 and1,946 drops respectively. Configured probabilities
are not asserted to equal a precise observed physical packet-loss percentage;
TCP/offload segmentation and retransmissions affect these counters. Per-run
environment/image identifiers are alongside the reports.

GitHub Actions for the pushed implementation was blocked before any runner
started by account payment/spending limits. Local Docker evidence above is not
a claim that the Linux CI gate passed; rerun it after that account block is fixed.
