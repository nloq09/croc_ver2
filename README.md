<p align="center">
  <a href="https://getcroc.com"><img src="web/src/assets/croc.jpg" width="408px" border="0" alt="croc"></a>
  <br>
  <a href="https://github.com/schollz/croc/releases/latest"><img src="https://img.shields.io/github/v/release/schollz/croc" alt="Version"></a>
  <a href="https://github.com/schollz/croc/actions/workflows/ci.yml"><img src="https://github.com/schollz/croc/actions/workflows/ci.yml/badge.svg" alt="Build Status"></a>
  <a href="https://github.com/sponsors/schollz"><img alt="GitHub Sponsors" src="https://img.shields.io/github/sponsors/schollz"></a>
</p>
<p align="center">
  <strong>This project’s future depends on community support. <a href="https://github.com/sponsors/schollz">Become a sponsor today</a>.</strong>
</p>


## About

`croc` is a tool that allows any two computers to simply and securely transfer files and folders. AFAIK, _croc_ is the only CLI file-transfer tool that does **all** of the following:

- Allows **any two computers** to transfer data (p2p with relay fallback)
- Provides **end-to-end encryption** (using PAKE)
- Enables easy **cross-platform** transfers (Windows, Linux, Mac, [Browser](https://getcroc.com))
- Allows **multiple file** transfers
- Allows **resuming transfers** that are interrupted
- No need for local server or port-forwarding
- **IPv6-first** with IPv4 fallback
- Can **use a proxy**, like Tor

For more information about `croc`, see [my blog post](https://schollz.com/tinker/croc6/) or read a [recent interview I did](https://console.substack.com/p/console-91).

## Multi-receiver sessions (stock relay)

Share the same files with 1–20 receivers using this fork on the sender and receivers.
Coordination runs in the clients using ordinary stock croc relay rooms, including
public relays. Each receiver has an independent one-to-one transfer and PAKE key.
The default `send` and receive commands retain their existing behavior.

```sh
# Sender: prints one m1-... invitation after creating the parent session.
croc send --multi --max-receivers 5 file.zip folder/

# Or finish after three receivers have verified their downloads:
croc send --multi --max-receivers 3 --multi-until 3 file.zip

# Run on each receiver, and paste the SAME invitation when prompted.
croc
```

Use the same `--pass` on relay, sender, and receivers if changing the default
relay password. `--max-receivers` (alias `--max-concurrent-receivers`) defaults to
5 and accepts 1–20 **concurrent**
receivers. Failed, cancelled and completed transfers return their slots, so new
receivers can join while others are transferring. The sender stays available
until Ctrl+C or `--multi-duration` (default/max 30m), even after a receiver
finishes. `--multi-until N` stops after N verified completions (1–20). A duration
timeout exits with an error; Ctrl+C shuts down cleanly. Pending authentication
times out after 20s and each child transfer after 10m. Per-parent admission is
bounded to 100 allocations. The stock relay's independent per-IP and per-room
admission limits still apply, particularly for clients sharing one public IP.

Sender progress shows a short random receiver ID, state, percentage, logical
payload bytes sent, SHA-256 verified bytes, recent payload upload speed and
total upload. Verified bytes stay zero until the receiver hashes all files and
sends an authenticated final receipt. TTY output updates separate receiver
rows; redirected output uses plain lines, coalesced every 250ms. No receiver IP,
machine ID, room nonce or transfer key appears in the default progress output.

An explicit `--relay` overrides the invitation-selected public relay. Legacy local
relay discovery, text, QR codes, `--ask`, symlinks, debug and quiet mode are unsupported.
Current clients send ordinary two-party relay handshakes; older multi clients must
upgrade to use this coordination protocol. Multi mode cannot be
combined with `--store`; stored transfers retain their separate lifecycle.

See [current stock-relay commands, protocol and validation](docs/mesh/stock-relay.md).
The historical extended-relay backend remains opt-in. See the
[phase 02 report](docs/multi-receiver-phase2.md) for state transitions, protocol
negotiation, cleanup and reproducible E2E commands. The
[phase 01 report](docs/multi-receiver-phase01.md) records the original MVP.

### Independent resume and receiver restart (phase 03)

Enable recovery on the sender using updated sender and receiver clients.
Stock relays support the default client-owned coordination path:

```sh
croc --relay YOUR_RELAY:9009 send --multi --multi-resume --max-receivers 3 --multi-until 3 large-file.zip

# Each receiver uses its own existing output directory and pastes the same invitation.
croc --relay YOUR_RELAY:9009 --out receive-C
```

Temporary connection loss retries automatically. After killing/restarting a
receiver, run the same receive command with the **same invitation and output
directory**. The sender stays running; the other receivers continue normally.
An encrypted `.croc-resume/` checkpoint restores the receiver's identity. Token
and key material never appear in process arguments. Previously accepted metadata
does not prompt again for that unchanged transfer.

Recovery requires both the invitation and that receiver's checkpoint. Treat the
checkpoint directory as private; do not share it. Each attempt uses a fresh child
room and PAKE key. Existing disk blocks are rehashed against the authenticated
source manifest before being skipped; no filename, size or zero-byte heuristic is
treated as proof. The final whole-file SHA-256 check remains mandatory.

The recovery window is two minutes after disconnect, bounded by the parent TTL,
with five leases per receiver identity including its first transfer. Existing
parent admission limits also count reconnects. Corrupt
or missing checkpoints safely start a new identity and revalidate disk bytes;
valid but wrong, expired or completed tokens are rejected. Sender restart recovery
is not supported. `.croc-resume` and short-name aliases are reserved in multi mode.

Progress adds `attempt` and `recovered` bytes; total upload still includes all
attempts. See [the resume report and runnable E2E](docs/multi-receiver-resume.md).

### Shared bandwidth and 20-receiver benchmarks (phase 04)

```sh
croc --relay YOUR_RELAY:9009 send --multi --max-concurrent-receivers 20 --max-upload-rate 8MiB/s --receiver-inflight 2 --multi-until 20 file.zip
```

`--max-upload-rate` is a single native payload budget shared by the parent:
`8MiB/s` means 8 × 1024² bytes/s total; `8MB/s` means 8,000,000 bytes/s; `0`
means unlimited. Round-robin grants and bounded in-flight chunks keep a stalled
peer from blocking the others. `--throttleUpload 2m` remains an optional 2 MiB/s
per-receiver cap in multi mode. Rates apply before compression/encryption, and
the common burst is 64 KiB. Ordinary transfers retain their existing behavior.

The new sender prints aggregate queue/in-flight, throughput, recovery, failure,
heap and goroutine metrics alongside receiver progress. A controlled loopback/NAT
20-client setup needs relay admission limits sized for all endpoints; its default
30 joins/source/minute may be exhausted. The benchmark harness configures its
private relay explicitly and verifies SHA-256 on every destination. See the
[phase 04 report, results and runnable commands](docs/multi-receiver-benchmark.md)
and [raw benchmark CSV/JSON](docs/benchmarks/).

### Independent direct paths and relay fallback (phase 05)

Multi-receiver is a **feature of this fork**, not an upstream croc guarantee.
Multi continues to default to croc relay. Opt into native Tailcat direct/DERP
negotiation separately for each receiver using an explicitly configured TLS DERP
bootstrap owned by your deployment:

```sh
croc --relay YOUR_RELAY:9009 send --multi --multi-resume --transport auto --tailcat-region region.json --max-receivers 5 --multi-until 5 --max-upload-rate 8MiB/s file.zip

# Receivers paste the same invitation, each in its own output directory:
croc --relay YOUR_RELAY:9009 --out received

# Check every declared relay port, multi capability and the configured password:
croc --relay YOUR_RELAY:9009 relay-check --ports 9009,9010
```

Phase05 sender and receivers negotiate `multi-hybrid-v1`; use phase04-or-newer
relay. The existing PAKE-bound Tailcat implementation supplies direct UDP paths
and TLS DERP fallback. If that setup is unavailable, `auto` selects the normal
encrypted croc relay. If an active Tailcat data connection breaks, recovery
rehashes disk blocks and authenticates a fresh child over croc relay, without
restarting the other receivers. Progress adds `transport=croc-relay`,
`tailcat-direct`, `tailcat-derp` or `tailcat-connecting`.

`--transport derp` retains the native CLI meaning: require Tailcat, including
its direct path when available; it forbids croc-relay fallback. Hybrid requires
`--multi-resume` and `--tailcat-region`; it never fetches a public DERP map.
The control relay must remain available even for direct transfers. Parent state
does not survive sender or relay restart; start a new session after either.

See the [phase05 implementation, tests and benchmark report](docs/multi-receiver-production.md),
[self-host operations and region JSON](docs/self-hosted-relay.md),
[threat model](docs/multi-receiver-threat-model.md), and
[fork release/rollback checklist](docs/multi-release-checklist.md).

### Experimental mesh foundation (phase 01)

```sh
croc --relay YOUR_RELAY:9009 send --mesh --max-receivers 2 --multi-until 2 dataset.bin
croc --relay YOUR_RELAY:9009 --out received
```

`--mesh` is a fork-only experimental manifest/chunk foundation. It implies
`--multi --multi-resume`, signs one immutable swarm manifest, authenticates it
over each sender/receiver PAKE control channel and verifies every 32KiB chunk
with SHA-256 **before writing it**. Whole-file SHA-256 and recovered disk chunks
are rechecked before completion. New endpoints are required; an old peer gets a
`mesh-v1` upgrade error. Ordinary single/multi behavior remains unchanged.

This phase has **no discovery, receiver-to-receiver transfer or seeding**. Limits
are 1024 file/directory entries, 65536 chunks (at most2GiB), and8MiB envelope;
regular files, zero-byte files and short final chunks are supported. See the
[architecture/threat model](docs/mesh/architecture.md) and
[phase report, API and reproducible tests](docs/mesh/phase-01.md).

### Experimental mesh control plane (phase 02)

```sh
croc --relay YOUR_RELAY:9009 mesh-control --listen dataset.bin --max-peers 3 --duration 90s
# In three peer terminals, export CROC_SECRET with the displayed m2- invitation:
croc --relay YOUR_RELAY:9009 mesh-control --expect-peers 2 --duration 20s
```

This separate relay-only command implements sender-authorized discovery,
short-lived signed admission and independent PAKE-confirmed peer links carrying
authenticated heartbeat/metadata. It sends no file content. Optional `--seed`
records consent; `--stop-seed-after 5s` revokes it while keeping membership.
Actual chunk-serving permission additionally requires phase01 verified chunks
from the exact manifest; no receiver-to-receiver file serving exists yet.
It does not change `send --mesh` or accept `m1-` invitations. See the
[working CLI, APIs and test report](docs/mesh/phase-02.md) and
[control protocol, security and bounds](docs/mesh/control-plane.md).

### Experimental peer chunk exchange (phase 03)

```sh
croc --relay YOUR_RELAY:9009 mesh-transfer --listen dataset.bin --max-peers 2 --duration 90s
# Export CROC_SECRET with the displayed m3- invitation in receiver terminals.
croc --relay YOUR_RELAY:9009 mesh-transfer --out received-B --seed --duration 60s
# Start C after B completes; B remains online to seed verified chunks.
croc --relay YOUR_RELAY:9009 mesh-transfer --out received-C --duration 40s
```

`mesh-transfer` sends actual peer DATA over authenticated private-relay links.
It verifies every chunk before temporary-file writes, rehashes seed reads and
publishes only after full SHA256 verification, without replacing an existing file.
The MVP supports one regular file up to32MiB; seed consent is off by default.
It is separate from `send --mesh` and `mesh-control`, with explicit `m3-`/
`mesh-chunks-v1` negotiation. See [working commands, measured A/B/C and baseline](docs/mesh/phase-03.md)
and [protocol, scheduler, nonce rules and limits](docs/mesh/chunk-exchange.md).

### Mesh churn and verified restart (phase 04)

Add `--resume` on a `mesh-transfer` receiver to retain an encrypted checkpoint
after interruption. Restart with the same `CROC_SECRET`, output directory and
still-running sender. A fresh admission is required; every reused disk chunk is
hashed against the sender-authenticated manifest before HAVE or seeding.
Mesh checkpoints expire after five minutes and do not restore authority after
a sender restart. An existing final file is reused only if its entire SHA256 matches.

`--continue-peers` optionally keeps already authorized pair links when the
source disconnects, bounded by their existing signed ticket expiry (default30s).
There is no offline join or renewal. Missing chunks produce an explicit
`insufficient availability` error. Explicit authenticated revocation terminates
membership. Revocation cannot erase bytes already downloaded or instantly reach
offline nodes; surviving tickets remain valid only until their expiry.

Mesh supports1–10 receivers (`--max-peers` on all endpoints). Seed stays opt-in,
with a default shared1MiB/s payload ceiling. `--max-upload-rate`,
`--per-link-upload-rate` and the existing global `--throttleUpload` use the native
multi upload scheduler. Native multi resume retains its separate1MiB block
schema; mesh uses32KiB chunk IDs. See [commands, limits and real fault tests](docs/mesh/phase-04.md).

### Experimental mesh scaling (phase 05)

`mesh-transfer --scalable` negotiates `m4-`/`mesh-chunks-v2`: one file up to
2GiB,20 receivers, a bounded degree-four peer graph and at most30minutes.
Use `--mesh-max-peers 20` on all endpoints. Legacy m3 keeps its original limits.
Seeding stays opt-in with a default shared1MiB/s payload ceiling;
`--seed-concurrency` bounds workers and `--metrics=false` suppresses numeric
status. Control and peer traffic share one group room on an upgraded relay;
`--mesh-relay-only=false` fails explicitly. Native Tailcat direct/DERP remains
available in ordinary transfers and is measured separately in the benchmarks.

See the [operations, threat model and CLI](docs/mesh/README.md),
[measured benchmark methodology/results](docs/mesh/benchmark.md),
[implementation/validation report](docs/mesh/phase-05.md), and
[experimental release checklist](docs/mesh/release-checklist.md).
`compose.mesh.yml` provides a hardened private relay; the separate isolated
netem laboratory tests packet loss without changing public infrastructure.

### Experimental automatic distribution

`croc --relay YOUR_RELAY:9009 auto-transfer --listen dataset.bin --receivers 5`
uses an `a1-` invitation, waits for the authenticated cohort and chooses
sender-only or mesh delivery before sending the requested file. A heuristic
uses cohort size, seed consent, file size and the configured upload ceiling;
mesh source-speed learning uses verified chunks of the requested file itself.
Receivers use `croc --relay YOUR_RELAY:9009 auto-transfer --out received --seed`
to consent to peer upload. The sender and each receiver keep one connection
to the same group room for the entire transfer. Auto-transfer requires an
upgraded relay.
See [commands, decision policy and source fallback](docs/mesh/auto-transfer.md).

![Example](src/install/customization.gif)

## No-install

You can use croc without installing anything at [getcroc.com](https://getcroc.com).

The browser version is fully compatible with the CLI, so you can send and receive files between them.

## Install

You can download [the latest release for your system](https://github.com/schollz/croc/releases/latest), or install a release from the command-line:

```bash
curl https://getcroc.com | bash
```

The installer places **croc** and **croc-update** in the same directory. Standalone
release archives include both binaries too. To upgrade:

```bash
croc update       # check croc and prepare the updater when needed
croc-update       # update the croc active on PATH
```

The updater shows download progress with transferred bytes. Each command asks
before changing a binary. Pass `--yes` to each command to skip
its confirmation. Protected directories such as `/usr/local/bin` may still
require authentication: the command requests `sudo` or `doas` on Unix, or UAC
approval on Windows. Writable custom prefixes work without elevation:

```bash
curl https://getcroc.com | bash -s -- -p "$HOME/.local/bin"
```

`croc update --check` reports croc release availability without installing;
`croc-update --check` checks the croc active on `PATH`. Direct helper use selects
that executable first, including a user-owned installation such as
`$HOME/go/bin/croc`. If croc is absent from `PATH`, it installs beside the helper.
Use `croc-update --path /path/to/croc` to select a particular installation.
When croc is current, `croc update` prints only its up-to-date message. When a
new release is available, it ensures the helper is ready and prints
`Run: croc-update`. `croc upgrade` is an alias for `croc update`. Neither binary
overwrites itself or automatically downgrades a newer installed version.

If an older `croc update` reports that the running executable is not writable,
run the installer once to obtain this pair. Subsequent upgrades use the commands
above. Manually extracted standalone archives do not need installer registration.
Package-managed installations use their owning package manager instead.

When the CLI sends or receives a transfer, it checks for a newer croc release at
most once every 24 hours. The check runs in the background and any update notice
is shown after the transfer finishes. Network and release-service failures in
background checks are ignored; `--quiet` suppresses the notice. Set
`CROC_DO_CHECK=0` or `CROC_NO_UPDATE_CHECK=1` (`CROC_NO_UPDATE_CHECK` takes `1`, `0`,
`true` or `false`), or run `croc --no-update-check send [filename]`, to skip the
check. To keep skipping it, export `CROC_NO_UPDATE_CHECK=1`, or add `--remember` to a
regular send or receive that uses `--no-update-check`. `--remember` saves all of that
run's settings, including a receive code, and replaces earlier ones. Each side
remembers them separately.

### On macOS

Using [Homebrew](https://brew.sh/):

```bash
brew install croc
```

Using [MacPorts](https://www.macports.org/):

```bash
sudo port selfupdate
sudo port install croc
```

### On Windows

You can install the latest release with [Scoop](https://scoop.sh/) or
[Chocolatey](https://chocolatey.org/):

```bash
scoop install croc
```

```bash
choco install croc
```

### Using nix-env

You can install the latest release with [Nix](https://nixos.org/):

```bash
nix-env -i croc
```

### On NixOS

You can add this to your [configuration.nix](https://nixos.org/manual/nixos/stable/#ch-configuration):

```nix
environment.systemPackages = [
  pkgs.croc
];
```

### On Alpine Linux

Enable the community repository for your Alpine release, then install:

```bash
apk add croc
```

Check the [Alpine package index](https://pkgs.alpinelinux.org/packages?name=croc)
for your branch's version. Stable branches can carry older releases; see the
[distribution status](packaging/distributions/status.md) before selecting one.

### On Debian and Ubuntu

The [pkg.haus archive](https://pkg.haus/) provides third-party Debian packages.
Follow its repository setup and supported-release instructions before running:

```bash
sudo apt install croc
```

For a release that includes upstream `.deb` downloads, download the file matching
`dpkg --print-architecture` from the [release page](https://github.com/schollz/croc/releases).
Replace `VERSION` and `ARCH` below with the downloaded filename:

```bash
sudo apt install ./croc_VERSION-1_ARCH.deb
```

This downloaded-package method also applies to older Debian and Ubuntu releases
that do not provide croc in their configured repositories. It does not add an APT
repository; download a newer package to upgrade it.

### On Fedora and openSUSE

For a release that includes upstream `.rpm` downloads, choose the file matching
`rpm --eval '%{_arch}'` from the [release page](https://github.com/schollz/croc/releases).
Replace `VERSION` and `ARCH` with the downloaded filename:

```bash
sudo dnf install ./croc-VERSION-1.ARCH.rpm
# On openSUSE:
sudo zypper install ./croc-VERSION-1.ARCH.rpm
```

These downloads install the CLI, manual, license notices, and shell completions.
They require `ca-certificates` and start no background services. Upgrade them
through the package manager; `croc update` leaves package-owned binaries intact.
See [Linux packaging](packaging/README.md) for architectures and verification.

### On Arch Linux

Install with `pacman`:

```bash
pacman -S croc
```

### On Termux

Install with `pkg`:

```bash
pkg install croc
```

### On FreeBSD

Install with `pkg`:

```bash
pkg install croc
```

### On Linux, macOS, and Windows via Conda

You can install from [conda-forge](https://github.com/conda-forge/croc-feedstock) globally with [`pixi`](https://pixi.sh/):

```bash
pixi global install croc
```

Or install into a particular environment with [`conda`](https://docs.conda.io/projects/conda/):

```bash
conda install --channel conda-forge croc
```

### On Linux, macOS via Docker

Add the following one-liner function to your ~/.profile (works with any POSIX-compliant shell):

```bash
croc() { [ $# -eq 0 ] && set -- ""; mkdir -p "$HOME/.config/croc"; docker run --rm -it --user "$(id -u):$(id -g)" -v "$(pwd):/c" -v "$HOME/.config/croc:/.config/croc" -w /c -e CROC_SECRET docker.io/schollz/croc "$@"; }
```

You can also just paste it in the terminal for current session. On first run Docker will pull the image. `croc` via Docker will only work within the current directory and its subdirectories.

### Build from Source

If you prefer, you can [install Go](https://go.dev/dl/) and build from source (requires Go 1.27.3+):

```bash
go install github.com/schollz/croc/v11@latest
```

### On Android

There are F-Droid apps available:

- [crocgui](https://f-droid.org/packages/com.github.howeyc.crocgui/) — original port (Go, basic UI)
- [croc-app](https://f-droid.org/en/packages/com.dking.crocapp/) — native Kotlin/Jetpack Compose client with a modern, mobile-first interface
- [FlCroc](https://github.com/576576/FlCroc) — cross-platform Flutter GUI (Android, Windows, Linux) that wraps the `croc` binary as its transfer core.

### On Desktop

Community made desktop apps:

- [Croc GUI](https://github.com/interfluve-wav/croc-gui) — unofficial desktop GUI for macOS, Windows, and Linux that bundles the `croc` binary for drag-and-drop transfers, QR codes, LAN mode, and relay/proxy options.
- [croc-desktop](https://github.com/SihanTeng/croc-desktop) — unofficial desktop GUI for Linux, macOS, and Windows (experimental iOS/Android) built with Wails v3; embeds croc in-process for send/receive, QR codes, history, logs, and optional relay hosting.
- [Swamp Swap](https://github.com/Ferase/SwampSwap) — unofficial PyQt6 GUI desktop app for macOS, Windows, and Linux, requires installing `croc` on its own normally in order to use. Made to be compact and simple.

## Usage

To send a file, simply do:

```bash
$ croc send [file(s)-or-folder]
Sending 'file-or-folder' (X MB)
Code is: code-phrase
```

Then, to receive the file (or folder) on another computer, run:

```bash
croc code-phrase
```

Folder transfers include Git repository metadata (`.git`) without an extra flag,
using the normal acceptance and overwrite handling. Paths containing `.ssh` or
`.gnupg` components are still rejected, including case variants.

The code phrase is used to establish password-authenticated key agreement ([PAKE](https://en.wikipedia.org/wiki/Password-authenticated_key_agreement)) which generates a secret key for the sender and recipient to use for end-to-end encryption.

### Share a terminal with `croc ssh`

On Linux, macOS, FreeBSD, or OpenBSD, start a shared terminal with:

```bash
croc ssh
```

The host receives separate six-word invitations for read/write and read-only
participants. On Unix, a participant keeps the invitation out of the process
list by joining with the command croc prints:

```bash
CROC_SECRET='six-word-invitation' croc ssh
```

Everyone sees one persistent terminal. Multiple read/write participants may
type; read-only participants receive the same output but their input is
discarded. 

This does not expose an SSH daemon or require an account, public IP, inbound
port, or SSH key setup. The invitation authenticates an ephemeral Tailcat
WireGuard path and pins an ephemeral SSH host key. Tailcat uses DERP when it
cannot establish a direct path; if Tailcat itself is unavailable, the client
reauthenticates and carries the pinned SSH stream over the ordinary croc relay.
Remote commands, forwarding, and SFTP are disabled. Anyone who receives an
invitation has the role printed beside it until the host stops, so treat both
invitations as secrets. 

See the
[SSH sharing design and security guide](src/docs/SSH_SHARING.md) for protocol,
reconnection, platform, relay, and threat-model details.

### Customizations & Options

#### Encrypted temporary storage

When an immediate peer-to-peer transfer is inconvenient, `croc` can upload
regular files as client-side encrypted ciphertext:

```bash
croc store [file1] [file2]
croc store --downloads 3 --expiration 3d [file1] [file2]
croc store --url https://files.example.com [file1] [file2]
```

The original `croc send --store` syntax remains supported, with
`--store-downloads`, `--store-expiration`, and `--store-url` settings.

The command prints a browser link and a CLI token. The transfer expires after
the selected lifetime, measured from successful upload completion, or after
its configured number of receivers download, authenticate, and verify every
file—whichever happens first. The lifetime defaults to one day and accepts
whole minutes (`m`), hours (`h`), days (`d`), or weeks (`w`). The download
limit defaults to one. Both values are subject to server policy. Run `croc`
with no arguments and paste the token at the prompt to receive it. For
automation, keep the token out of the process list:

```bash
CROC_STORE_TOKEN='croc-store-v1....' croc --out ./downloads
```

The browser link has the form
`https://host/s/id#v1.decryption-key`. The decryption key is after `#` because
URL fragments are not included in HTTP requests, so the storage service gets
the opaque transfer ID but not the key. The full link is still a secret: anyone
who has it can decrypt the files and claim one of the allowed downloads.

While a transfer remains available, its sender can delete it with the locally
saved revoke receipt:

```bash
croc --revoke [transfer-id]
```

Stored mode is opt-in and separate from croc's normal live relay transfers. A
self-hosted service can be selected with `croc store --url` (or
`croc send --store --store-url`) or `CROC_STORE_URL`.
See [the stored-transfer design and operator guide](src/docs/STORED_TRANSFERS.md)
for protocol, privacy, limits, and deployment details.

#### Using `croc` on Linux or macOS

On Linux and macOS, the sending and receiving process is slightly different to avoid [leaking the secret via the process name](https://nvd.nist.gov/vuln/detail/CVE-2023-43621). You will need to run `croc` with the secret as an environment variable. For example, to receive with the secret `***`:

```bash
CROC_SECRET=*** croc
```

For single-user systems, the default behavior can be permanently enabled by running:

```bash
croc --classic
```

#### Custom Code Phrase

You can send with your own code phrase (must be at least 6 characters):

```bash
croc send --code [code-phrase] [file(s)-or-folder]
```

For default public transfers, SHA-256 of the exact code modulo the ordered
three-relay pool determines which deployment both peers use. An automatically
generated sender probes all three relays and generates a normal EFF code that
maps to the first healthy one to respond. A custom code maps directly without probing
or fallback. `--relay`, `CROC_RELAY`, `--ip`, and local-only transfers bypass
this public routing rule. The generated sender caches the winning address in
`best-relay` alongside croc's other configuration files, then reuses it without
probing. A relay connection failure removes the cache so the following send
measures the pool again; deleting the file also forces a new measurement.

#### Allow Overwriting Without Prompt

To automatically overwrite files without prompting, use the `--overwrite` flag:

```bash
croc --yes --overwrite <code>
```

#### Keep Both Files Without Prompt

To keep an existing file and receive the incoming one under a new name (e.g. `video (1).mkv`), use the `--rename` flag:

```bash
croc --yes --rename <code>
```

#### Excluding Folders

To exclude folders from being sent, use the `--exclude` flag with comma-delimited exclusions. This does a case-insensitive **substring** match against each file's relative path, so any path containing one of the given strings anywhere is excluded:

```bash
croc send --exclude "node_modules,.venv" [folder]
```

If you need to exclude one specific file rather than every path containing a substring (for example, two files share a name at different depths and only one should be excluded), use `--exclude-file` instead. It takes comma-delimited relative paths and matches them **exactly**:

```bash
croc send --exclude-file "subfolder/image.jpg" [folder]
```

#### Use Pipes - stdin and stdout

You can pipe to `croc`:

```bash
cat [filename] | croc send
```

To receive the file to `stdout`, you can use:

```bash
croc --yes [code-phrase] > out
```

#### Send Text

To send URLs or short text, use:

```bash
croc send --text "hello world"
```

#### Send Multiple Files

You can send multiple files directly by listing the files and/or folders:

```bash
croc send [file1] [file2] [file3] [folder1] [folder2]
```

#### Show QR Code

To show QR code (for mobile devices), use:

```bash
croc send --qr [file(s)-or-folder]
```

The QR code opens `https://getcroc.com/?code=...`, where the web client
automatically connects in receive-only mode.

#### Use a Proxy

You can send files via a proxy by adding `--socks5`:

```bash
croc --socks5 "127.0.0.1:9050" send SOMEFILE
```

Relay hostnames are resolved by the proxy, so the client does not need a
working DNS server to reach the relay. Bare `host:port`, `socks5://host:port`,
and `socks5h://host:port` all use proxy-side relay DNS. Use an IP address for
the proxy itself when local DNS is unavailable. Set `--socks5` on both peers
(or use the `SOCKS5_PROXY` environment variable).

For a network that only permits proxy traffic, use `--transport relay` on the
sender to use the SOCKS5-capable relay transport for file data. The browser
client uses the browser's proxy settings for its WebSocket gateway connection;
the native CLI flag does not configure the browser.

### Data transport selection

The native CLI defaults to `--transport auto`. After the normal three-word-code
PAKE handshake, two compatible native clients create PAKE-bound Tailcat node
identities and open one or more TCP streams over an in-process Tailscale
userspace WireGuard network. Magicsock starts through DERP and promotes the
connection to a direct UDP path whenever NAT traversal succeeds. If the peer is
a browser, an older client, or Tailcat setup fails, both clients use croc's
existing relay data ports. The public spelling `--transport derp` is retained;
in strict mode it requires Tailcat support and disables croc-relay fallback.
Public DERP is best effort and may apply fairness limits; see Tailscale's
[DERP reference](https://tailscale.com/docs/reference/derp-servers) and
[performance guidance](https://tailscale.com/docs/reference/troubleshooting/poor-performance-tailnet).


#### Change Encryption Curve

To choose a different elliptic curve for encryption, use the `--curve` flag:

```bash
croc --curve p521 <codephrase>
```

#### Change Hash Algorithm

For faster hashing, use the `imohash` algorithm:

```bash
croc send --hash imohash SOMEFILE
```

#### Clipboard Options

By default, the code phrase is copied to your clipboard. To disable this:

```bash
croc --disable-clipboard send [filename]
```

To copy the full command with the secret as an environment variable (useful on Linux/macOS):

```bash
croc --extended-clipboard send [filename]
```

This copies the full command like `CROC_SECRET="code-phrase" croc` (including any relay/pass flags).

#### Quiet Mode

To suppress all output (useful for scripts and automation):

```bash
croc --quiet send [filename]
```

#### Self-host Relay

You can run your own relay:

```bash
croc relay
```

By default, it uses TCP ports 9009-9013. You can customize the ports (e.g., `croc relay --ports 1111,1112`), but at least **2** ports are required.

Each relay port allows 64 incomplete handshakes in total and 32 per source IP.
Clients must send their first complete protocol message within 60 seconds and
finish the handshake within 5 minutes. Croc sends the first message automatically;
these deadlines do not limit how long an authenticated sender can wait for a
receiver or how long a transfer can run. Existing room and connection timeouts
still apply.

Use `--max-pending-handshakes`, `--max-pending-handshakes-per-source`,
`--first-message-timeout`, and `--handshake-timeout` to adjust these limits.
Their environment variables are `CROC_MAX_PENDING_HANDSHAKES`,
`CROC_MAX_PENDING_HANDSHAKES_PER_SOURCE`, `CROC_FIRST_MESSAGE_TIMEOUT`, and
`CROC_HANDSHAKE_TIMEOUT`. All values must be positive; the total limit and overall
timeout always bound the per-source allowance and first-message timeout.

Users behind the same NAT or proxy share a source allowance, including browser
users connecting through the same croc-web bridge. Raising the per-source limit
to the total limit removes the protection against one source filling the pool.
These concurrent handshake limits are separate from the source and room join
rate limits. Fast-admission tokens also use the bounded handshake pool; several
source IPs can still fill it.

To send files using your relay:

```bash
croc --relay "myrelay.example.com:9009" send [filename]
```

#### Self-host Relay with Docker

You can also run a relay with Docker:

```bash
docker run -d -p 9009-9013:9009-9013 -e CROC_PASS='YOURPASSWORD' docker.io/schollz/croc
```

To send files using your custom relay:

```bash
croc --pass YOURPASSWORD --relay "myreal.example.com:9009" send [filename]
```

To use custom ports, set `CROC_PORTS` (comma-separated) or `CROC_PORT` (base port):

```bash
docker run -d -p 9010-9011:9010-9011 -e CROC_PORTS='9010,9011' -e CROC_PASS='YOURPASSWORD' docker.io/schollz/croc
```

#### Web client

The React/Vite client in [`web/`](web/) can send and receive multiple files and
join `croc ssh` sessions hosted by normal CLI peers. File and text transfers use native TypeScript and browser APIs without WebAssembly.
The production client and the separate SSH WebAssembly runtime are bundled only in the standalone `croc-web` server, keeping generated
assets and web-server code out of the cross-platform `croc` binary. Linux
amd64 builds of `croc-web` are published separately with each release. It
serves both the site and its same-origin WebSocket relay:

```bash
croc-web getcroc.com
```

This binds to `127.0.0.1:9014` by default for an HTTPS reverse proxy. `/`
serves the website and `/ws` bridges to the code-selected public relay at
`1.getcroc.com`, `2.getcroc.com`, `3.getcroc.com`, or `4.getcroc.com`. For a directly
accessible local development server, `croc-web localhost:5173` binds and
serves on `localhost:5173`. Use `--bind`, `--relays`, and `--ports` before the
website address to customize the local listener or upstream croc relay.

Run `make build-web` to generate the ignored production assets and build a
local server. See [`web/README.md`](web/README.md) for frontend development,
custom relay, and reverse-proxy instructions.

## Deployment

### Disco

[Disco](https://disco.cloud/) is used to deploy. The root [`Dockerfile`](Dockerfile) and [`disco.json`](disco.json) deploy the
`croc-web` web client and `croc` TCP relay as two Disco services built from the
same image.
Disco serves the website over HTTPS, while relay ports 9009-9017 are published
directly as TCP ports.

Set the deployment environment variables with:

```bash
disco env:set \
  SITE_URL=yoururl.com \
  CROC_RELAY_PORTS=9009,9010,9011,9012,9013,9014,9015,9016,9017 \
  CROC_PASS=yourpass \
  --project croc
```

`SITE_URL` must be the public website hostname without `https://`. Change the
project name if it is not `croc`. The `web` service mounts the named
`croc-store` volume at `/www/croc/storage`, which is also its configured
`--store-dir`, so stored ciphertext and metadata survive container replacement
and redeployment. The `web` service also reserves published TCP port 9020 and
maps it to unused container port 65535. This deliberate port collision makes
Disco stop the previous volume-owning web service before starting its
replacement, avoiding concurrent access to the store. Port 9020 carries no
application traffic and should remain blocked by the server firewall.

Stored-upload policy can be set per deployment without editing `disco.json`:

```bash
disco env:set \
  CROC_STORE_CREATE_RATE=60 \
  CROC_STORE_ACTIVE_UPLOADS=10 \
  CROC_STORE_UPLOAD_TIMEOUT=5m \
  CROC_STORE_TRUSTED_PROXY=VERIFIED_PROXY_IP/32 \
  --project croc --disco YOUR_DISCO_HOST
```

Replace the proxy placeholder with the socket source address seen by croc.
With Docker Swarm routing, this can be the `lb-disco-main` endpoint shown by
`docker network inspect disco-main`, rather than Caddy's container address.
Verify the source on each instance and again after Docker network changes.
Caddy's normal forwarding configuration supplies `X-Forwarded-For`; verify
that different external clients remain distinct and that a forged incoming
header cannot choose their accounting IP. Do not edit Disco-generated Caddy
configuration or trust an entire private network to work around a mismatch.

The values above are deployment overrides; croc's defaults remain five creation
attempts per hour and two unfinished uploads per IP. `CROC_STORE_DOWNLOADS`
controls downloads from each link and does not raise upload limits. See the
[stored-transfer operator guide](src/docs/STORED_TRANSFERS.md) for timeout,
cleanup, and rate-limit response behavior.

The ports in `CROC_RELAY_PORTS` must match the `publishedPorts` entries in
the `relay` service in [`disco.json`](disco.json); do not include the web
service's deployment-only port 9020. Disco cannot generate host port mappings
from an environment variable. Make sure the relay TCP ports are also open in
the server's firewall or cloud security group.

## Acknowledgements

`croc` has evolved through many iterations, and I am thankful for the contributions! Special thanks to:

- [@warner](https://github.com/warner) for the [idea](https://github.com/magic-wormhole/magic-wormhole)
- [@tscholl2](https://github.com/tscholl2) for the [encryption gists](https://gist.github.com/tscholl2/dc7dc15dc132ea70a98e8542fefffa28)
- [@skorokithakis](https://github.com/skorokithakis) for [proxying two connections](https://www.stavros.io/posts/proxying-two-connections-go/)

And many more!
