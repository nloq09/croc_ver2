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


## Gửi tệp cho nhiều người

Bản CLI trên nhánh này gửi một tệp cho nhiều người qua một phòng relay.
Mỗi máy nhận tải từ người gửi qua relay, kiểm tra SHA-256 rồi tự thoát.
Người gửi giữ phòng mở đến hết thời lượng để người đến sau có thể tải.
Relay cần chạy bản được build từ nhánh này.

```sh
go build .
export CROC_PASS='your-private-relay-password'
./croc relay --host 0.0.0.0 --ports 9009,9010
```

Trên máy gửi, đặt cùng `CROC_PASS` rồi chạy lệnh sau. Chia sẻ mã mời
`g1-` với những người nhận qua kênh riêng.

```sh
./croc --relay YOUR_RELAY:9009 mesh-transfer --listen dataset.bin --max-peers 5 --duration 90s
```

Trên từng máy nhận, đặt cùng `CROC_PASS` và mã mời vào `CROC_SECRET`.

```sh
CROC_SECRET='<invitation>' ./croc --relay YOUR_RELAY:9009 mesh-transfer --out received --duration 90s
```

Trên PowerShell, dùng `go build -o croc.exe .`, `$env:CROC_PASS = '...'`,
`$env:CROC_SECRET = '...'` và thay `./croc` bằng `.\croc.exe`.

Mã `g1-` hỗ trợ tối đa 10 người nhận và một tệp đến 32 MiB. Thêm
`--scalable` ở máy gửi để tạo mã `g2-`, hỗ trợ tối đa 20 người nhận,
tệp đến 2 GiB và phiên tối đa 30 phút. Phòng bắt đầu gửi ngay khi người đầu
tiên tham gia. Nếu tải bị gián đoạn, chạy lại với cùng thư mục đích để dùng
lại các chunk đã xác minh. Nếu người gửi mở phòng mới, dùng mã mời mới.

Xem [hướng dẫn vận hành relay](docs/self-hosted-relay.md) và
[giới hạn của phòng gửi nhóm](docs/mesh/README.md).

## Install

Build from source to use the group-only CLI from this branch. The package and
release links below refer to versions already published upstream.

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

## Acknowledgements

`croc` has evolved through many iterations, and I am thankful for the contributions! Special thanks to:

- [@warner](https://github.com/warner) for the [idea](https://github.com/magic-wormhole/magic-wormhole)
- [@tscholl2](https://github.com/tscholl2) for the [encryption gists](https://gist.github.com/tscholl2/dc7dc15dc132ea70a98e8542fefffa28)
- [@skorokithakis](https://github.com/skorokithakis) for [proxying two connections](https://www.stavros.io/posts/proxying-two-connections-go/)

And many more!
