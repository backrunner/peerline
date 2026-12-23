# Peerline

Peerline is a terminal-first peer-to-peer file transfer tool.

It is built for the moments when you want to move files, folders, logs, build artifacts, or project snapshots directly between two machines without first uploading them to a cloud drive. One side opens a receive session, shares a human-friendly name and code, and the other side sends one or more paths. Peerline then tries to find the best route between the two peers and transfers the data with application-layer end-to-end encryption.

Peerline is not a sync service and it does not keep a permanent hosted copy of your files. It is closer to a terminal copy workflow: start a receiver, send one or more batches of paths, verify the transfer, and exit when you are done.

## Why Peerline Exists

- Direct handoff: transfer files and folders from one machine to another without using shared storage as the normal path.
- Human-friendly pairing: use readable names and codes instead of asking people to exchange long keys or machine identifiers.
- Flexible networking: publish compact discovery records to pkarr/mainline, discover peers through rendezvous and libp2p, and use fallback routes only when better paths are unavailable.
- Encrypted by default: authenticate the transfer with the shared code and encrypt file contents at the application layer.
- Safe file handling: archive multiple inputs with safe relative paths, BLAKE3 integrity checks, and non-overwriting output by default.

## How It Works

Peerline has two roles:

- Receiver: runs `peerline recv`, keeps listening for incoming transfers until you quit or the idle timeout expires, and prints a `name`, `code`, and direct endpoint.
- Sender: runs `peerline send`, points at the receiver by name/code or IP/code, and provides the files or folders to send.

For named transfers, the receiver publishes a short-lived descriptor keyed by the shared name and code. Peerline publishes that descriptor to multiple backends at once: a compact raw-binary pkarr announcement on the mainline DHT, the HTTP rendezvous service, and libp2p discovery records. The pkarr payload is budgeted to keep the signed DNS packet under 1000 bytes and retains the highest-value endpoints first when space is tight.

On send, Peerline launches HTTP rendezvous, pkarr/mainline, Kademlia, optional libp2p Rendezvous peers, and mDNS in parallel, streaming discovered routes immediately into a staggered Happy Eyeballs connection racer while additional fallback routes continue arriving in the background. Direct TCP and other non-relay routes are preferred ahead of relay fallback, and Tor/I2P candidates are delayed when another usable route already exists.

The built-in official rendezvous endpoint follows the release channel: alpha builds use `https://alpha.rendezvous.peerline.pwp.sh`, beta builds use `https://beta.rendezvous.peerline.pwp.sh`, and stable builds use `https://rendezvous.peerline.pwp.sh`. Official endpoints are mTLS-protected; official release assets can embed the client identity, while source builds can set `PEERLINE_RENDEZVOUS_CLIENT_IDENTITY_PATH` or `PEERLINE_RENDEZVOUS_CLIENT_IDENTITY_PEM` to a PEM bundle with the client certificate and private key. Set `PEERLINE_RENDEZVOUS_URLS` / `PEERLINE_RENDEZVOUS_URL` to point at another compatible rendezvous service. Use `PEERLINE_RENDEZVOUS_TOKEN` only when the rendezvous service expects a shared secret.

For direct transfers, the sender can skip discovery and dial an IP address or `host:port` directly. This is useful on the same network, over VPNs, or whenever the receiver already knows which address the sender should use. If you only provide an IP, Peerline probes the default direct window `43117-43121`.

During a transfer, Peerline performs a fast metadata scan into a manifest, preserves directories with safe relative paths, and streams compressed or raw archive chunks cut-through to the receiver in a single pass. The receiver verifies file sizes, per-file BLAKE3 hashes, and the full archive BLAKE3 digest before publishing files into the current directory. Existing files are kept by default; conflicting names receive a non-overwriting suffix unless `--overwrite` is used.

The secure session combines the shared code with prewarmed OPAQUE PAKE, X25519, ML-KEM, HKDF, ratcheted message keys, and ChaCha20-Poly1305. Discovery and Peerline transport routes can vary, but file contents stay encrypted by Peerline itself. The optional AirDrop compatibility receiver described below uses AirDrop's separate HTTPS protocol.

This revision uses Peerline protocol version 5, including cut-through streaming archives, prefix-verified resume checkpoints, full-duplex libp2p streaming, and authenticated completion acknowledgements across transports. Both peers must upgrade; older
protocol versions are rejected explicitly. See the
[compatibility policy and rejection behavior](docs/protocol-compatibility.md).

## iPhone and iPad

The native iOS app sends files and folders to a desktop running `peerline recv` and receives batches from `peerline send`. It uses the same Rust v5 transfer engine as the CLI. Pair with a name and code through HTTP rendezvous, or enter an IP address and code directly on a reachable network. Received files appear in the app’s Inbox and in Files. [Build and use the iOS app](ios/README.md).

## Install And Run

Install it with Homebrew from the shared personal tap:

```sh
brew tap backrunner/tap
brew install backrunner/tap/peerline
peerline --help
```

The Homebrew formula installs the matching macOS or Linux binary from the GitHub Release.

Use the npm package without installing it globally:

```sh
npx peerline@beta --help
```

Install it globally through npm:

```sh
npm install -g peerline@beta
peerline --help
```

The npm package is a small launcher. It runs a local `target/debug/peerline` or `target/release/peerline` during development; installed packages download the matching macOS, Linux, or Windows binary from the corresponding GitHub Release on first use, cache the current version locally, and prune older cached versions. If that first download takes longer than three seconds, the launcher shows a lightweight terminal progress line with download status and speed.

Run from source:

```sh
cargo run -p peerline-cli -- --help
```

Build a local binary:

```sh
cargo build --release -p peerline-cli
./target/release/peerline --help
```

Before the first transfer, check your local networking helpers:

```sh
peerline doctor
peerline setup
```

`peerline doctor` prints the current platform, Peerline config path, package manager detection, and dependency status. Use `peerline doctor --json` for machine-readable output.

`peerline setup` opens an interactive terminal checklist for missing dependencies, with install actions for macOS Homebrew, common Linux package managers, and Windows Chocolatey. It selects the first check that needs attention. Use the arrow keys to select a check, `PgUp`/`PgDn` to read longer instructions, and `Enter` to review the steps. Each executable command asks for confirmation. Press `r` to refresh, or run `peerline setup --no-tui` to print the plan.

Tor is optional, but installing the `tor` command gives Peerline onion routes when direct and relay paths are blocked. I2P is also optional: Peerline reuses an existing SAM bridge at `127.0.0.1:7656` when available, or may start an installed `i2pd`/`i2prouter` command for a receive session, but it does not edit or manage I2P router configuration. pkarr/mainline discovery is built into Peerline; there is no separate `bt` or `mainline` binary to install.

## Basic Usage

Start a receiver:

```sh
peerline recv
```

The receive dashboard shows the pairing name, code, and destination directory. Share the name and code privately with the sender. To use plain text, run `peerline recv --no-tui`. Example output follows.

```text
peerline recv
name: frost-827
code: fig-mint-rose-123456
direct: 0.0.0.0:43117
waiting for transfers over direct TCP, Tor onion, I2P, libp2p TCP, libp2p QUIC, DCUtR, WebRTC/TURN, relay fallback...
idle timeout: 10 min (change with --idle-timeout-minutes)
```

Send a file, multiple files, or a folder by name and code:

```sh
peerline send frost-827 fig-mint-rose-123456 ./file.txt
peerline send frost-827 fig-mint-rose-123456 ./file.txt ./notes.md ./photos
```

Receive with a saved name:

```sh
peerline set name frost-827
peerline recv
```

After a name is saved, you can receive with only a fresh code:

```sh
peerline recv fig-mint-rose-123456
```

Use a direct IP address when discovery is not needed:

```sh
peerline send 192.168.1.23:43117 ./file.txt --code=fig-mint-rose-123456
peerline send 192.168.1.23 ./folder --code=fig-mint-rose-123456
```

When the port is omitted, Peerline probes the default direct window `43117-43121`.

## Common Options

### Offline Bluetooth LE

BLE is an explicit, experimental file transport on macOS, Linux and Windows.
File bytes, authentication and acknowledgements travel over Bluetooth GATT; this
mode does not start TCP listeners, publish discovery records, or contact relays.
It uses the same OPAQUE, hybrid key exchange, encrypted archive and BLAKE3
verification as the other Peerline transports.

```sh
# Receiver: prints a short name and a code
peerline recv --ble --no-tui

# Sender: type the name and code printed by the receiver
peerline send --ble <name> ./file.txt ./folder --code <code>
```

Keep both devices nearby with Bluetooth enabled. Grant Bluetooth access to
Peerline or its hosting terminal when prompted on macOS. Linux requires a
running BlueZ service and permission to use its system D-Bus API. Windows
requires a Bluetooth adapter supporting LE peripheral advertising on the
receiver. The adapter must exist and be powered on before any scan or peripheral
advertisement starts. Ordinary `recv` / `send` do not initialize Bluetooth.
An OS machine name, internet connection, Wi-Fi and OS Bluetooth pairing
are not required. The code must be shared separately; it is never advertised.

The initial implementation uses conservative 19-byte chunks and acknowledged
GATT writes/read polling, so it is intended for small offline handoffs rather
than large files. It accepts one active sender, bounds buffering, times out
stalled sessions, and preserves partial archives for resume within a receive
session. BLE is selected explicitly and never silently falls back to IP.
Receive uses text output; send uses the existing progress UI when interactive.
Protocol simulation is covered by tests; physical interoperability and
throughput require two-device testing on each platform.

See [sendme architecture and BLE protocol notes](docs/sendme-and-ble.md).

### Resuming an interrupted Peerline transfer

Restart the receiver in the same destination directory. On the original sender,
send the same paths and compression setting using the receiver's current pairing
details. Peerline uses the saved sender identity and the archive's BLAKE3 hash
to find the matching checkpoint in `.peerline-resume`. A sender restart rebuilds
the archive and seeks to the offset advertised by the receiver.

Each active sender route ramps encrypted chunks from 16 KiB (for low-latency first-batch delivery) up to 512 KiB across a 16-chunk pipeline. The receiver decouples network reads from double-buffered 2 MiB disk batches. When those buffers fill,
the transfer waits for disk I/O. The receiver checkpoints the first chunk, then
after 8 MiB or on the next chunk after five seconds, and again at the end.
Only synchronized data with a published prefix-verified checkpoint
counts toward resume. On retry, the receiver discards any uncommitted tail,
verifies the saved prefix and full archive BLAKE3 hash before extraction, and resets cleanly to offset zero if source files changed in place. Completed transfers clear their
checkpoint, and later sessions clean up partials older than 24 hours.

Extraction publishes each verified file separately. If extraction is interrupted
after some files have appeared, a retry with default overwrite settings can create
numbered copies of those files.

### Terminal controls

In an interactive terminal, `send` and `recv` show archive progress, average speed and estimated time remaining when enough data is available. Resumed bytes are excluded from the speed estimate. After the last byte, wait for confirmation from the receiver.

| Key | Action |
| --- | --- |
| `?` or `F1` | Show shortcuts. `Esc` closes help. |
| `c` | Show or hide the code. It starts hidden on the sender and visible on the receiver. |
| `Tab` | Switch between activity and recent transfers. |
| `↑` / `↓` or `k` / `j` | Scroll a line. `PgUp` / `PgDn` scroll a page. |
| `Home` / `End` | Jump to the top or bottom. `End` resumes live activity. |
| `v` | Expand messages and show additional network logs in activity. |
| `r` | Retry a failed send when prompted. |
| `q` or `Ctrl+C` | Quit. `Esc` also quits when help is closed. |

### Optional clipboard copy

Names and codes remain short enough to type; Peerline does not use a long sendme
ticket. It does not write to the clipboard by default. To explicitly copy the
receive code, use `peerline recv --copy-code` (also works with `--ble`). A small
helper stays alive for 30 seconds even if the receive session ends, then attempts
to expire its copy. Clipboard history exclusion is requested; Windows cloud
clipboard exclusion is also requested.

On macOS/Windows, cleanup checks the native clipboard generation and text so a
later copy is preserved, including a later copy with identical text. Linux
releases only its own X11/Wayland selection. macOS offers no atomic
compare-and-clear API, so its final check is best effort. Cleanup cannot revoke
copies already stored by clipboard history/sync tools, affect manual terminal
selection copies, or run if the helper is killed. Type the code when those
limits are unacceptable.

### Experimental AirDrop receive

```sh
peerline recv --airdrop
peerline recv --airdrop --airdrop-max-mib 256
```

This optional macOS receiver publishes an AirDrop service over the native AWDL
interface. It requires working Bluetooth and Wi-Fi, an interactive terminal,
and explicit approval for each batch. Nearby Apple senders may discover
`Peerline <name>` in their AirDrop picker. Current Apple OS interoperability
still requires testing with physical devices; this is experimental, not a
qualified replacement for the system AirDrop receiver.

AirDrop sends file bytes over Wi-Fi/AWDL and HTTPS, independently of Peerline's
offline BLE channel. It uses Everyone-style discovery with **unverified sender
names**, not Apple ID/contact authentication or Peerline's PAKE/hybrid encryption.
It does not change system AirDrop settings. Linux and Windows fail explicitly
because this implementation requires macOS's native AWDL stack.

Only approved file/folder roots are accepted. Each batch is checked in private
staging and saved into a fresh `AirDrop-*` directory in the current directory.
Existing files are never overwritten. Links, special files, unsafe paths and
URL shares are rejected. Compressed and expanded batch data are each limited to
1 GiB by default; `--airdrop-max-mib` accepts 1–10240 MiB. Invalid or interrupted
uploads are discarded. Use Ctrl-C to stop or the existing idle timeout option.
See [AirDrop protocol and verification notes](docs/airdrop-receive.md).

Receiver options:

```sh
peerline recv [NAME_OR_CODE] [CODE] --port 43117
peerline recv [NAME_OR_CODE] [CODE] --overwrite
peerline recv [NAME_OR_CODE] [CODE] --no-tui
peerline recv [NAME_OR_CODE] [CODE] --no-relay-fallback
peerline recv [NAME_OR_CODE] [CODE] --no-upnp
peerline recv [NAME_OR_CODE] [CODE] --no-nat-pmp-pcp
peerline recv [NAME_OR_CODE] [CODE] --no-quic
peerline recv [NAME_OR_CODE] [CODE] --no-dcutr
peerline recv [NAME_OR_CODE] [CODE] --no-turn
peerline recv [NAME_OR_CODE] [CODE] --no-tor
peerline recv [NAME_OR_CODE] [CODE] --no-i2p
peerline recv [NAME_OR_CODE] [CODE] --i2p-sam 127.0.0.1:7656
peerline recv [NAME_OR_CODE] [CODE] --idle-timeout-minutes 30
peerline recv [NAME_OR_CODE] [CODE] --tunnel cloudflared
peerline recv [NAME_OR_CODE] [CODE] --tunnel localtunnel
peerline recv [NAME_OR_CODE] [CODE] --tunnel tmole
peerline recv [NAME_OR_CODE] [CODE] --tunnel tunnelmole
```

`--port` starts the 5-port direct window; Peerline will try that port and the next four.
`--idle-timeout-minutes` defaults to `10`; set it to `0` to wait until you quit manually.
Tor onion receive is attempted by default when the `tor` command is available; use `--no-tor` or `PEERLINE_DISABLE_TOR=1` to skip it.
I2P receive is attempted by default through SAM at `127.0.0.1:7656`; use `--no-i2p` or `PEERLINE_DISABLE_I2P=1` to skip it, and use `--i2p-sam` or `PEERLINE_I2P_SAM` when your SAM bridge listens elsewhere. Java I2P may require enabling SAM manually, while `i2pd` commonly exposes SAM through its own configuration.
`--tunnel` starts a public tunnel on the receiver side. `cloudflared`, `localtunnel`, and `tmole` are the public values; `tunnelmole` is accepted as an alias for `tmole`.

Sender options:

```sh
peerline send <name> <code> <path...> --compression auto
peerline send <name> <code> <path...> --compression none
peerline send <name> <code> <path...> --compression zstd
peerline send <name> <code> <path...> --compression lzma
peerline send <name> <code> <path...> --no-relay-fallback
peerline send <name> <code> <path...> --no-upnp
peerline send <name> <code> <path...> --no-nat-pmp-pcp
peerline send <name> <code> <path...> --no-quic
peerline send <name> <code> <path...> --no-dcutr
peerline send <name> <code> <path...> --no-turn
peerline send <name> <code> <path...> --no-tor
peerline send <name> <code> <path...> --no-i2p
peerline send <name> <code> <path...> --i2p-sam 127.0.0.1:7656
peerline send <name> <code> <path...> --tor-socks-proxy 127.0.0.1:9050
peerline send <name> <code> <path...> --retry-attempts 5
peerline send --name <name> --code <code> <path...>
```

Relay fallback is enabled by default. Direct and hole-punched routes are attempted before relay fallback; pass `--no-relay-fallback` on both sides when you want to require a direct or hole-punched path.
Send retries default to `5` attempts before the send TUI asks whether to retry the whole send.
In the send TUI, a failed attempt stays on screen and offers `r` to retry the same send or `q`/Esc to quit.

Network environment variables:

```sh
PEERLINE_RENDEZVOUS_URLS=https://rendezvous.example.net
PEERLINE_RENDEZVOUS_TIMEOUT_MS=5000
PEERLINE_RENDEZVOUS_TTL_SECS=120
PEERLINE_RENDEZVOUS_KEEPALIVE_SECS=60
PEERLINE_LIBP2P_RENDEZVOUS_PEERS=/dnsaddr/rzv.example.net/p2p/...
PEERLINE_PKARR_BOOTSTRAP=router1.example.net:6881,router2.example.net:6881
PEERLINE_RELAY_PEERS=/ip4/203.0.113.10/tcp/4001/p2p/...
PEERLINE_DISABLE_RELAY_FALLBACK=1
PEERLINE_DISABLE_MDNS=1
PEERLINE_DISABLE_UPNP=1
PEERLINE_DISABLE_NATPMP_PCP=1
PEERLINE_DISABLE_QUIC=1
PEERLINE_DISABLE_DCUTR=1
PEERLINE_DISABLE_TURN=1
PEERLINE_DISABLE_PUBLIC_TUNNELS=1
PEERLINE_DISABLE_TOR=1
PEERLINE_DISABLE_I2P=1
PEERLINE_I2P_SAM=127.0.0.1:7656
PEERLINE_ALLOW_LOOPBACK_DISCOVERY=1
PEERLINE_BOOTSTRAP=/dnsaddr/bootstrap.libp2p.io/p2p/...
PEERLINE_WEBRTC_ICE_SERVERS='[{"urls":["turn:turn.example.net:3478?transport=udp"],"username":"user","credential":"pass"}]'
```

`PEERLINE_RENDEZVOUS_URLS` should contain comma-separated compatible HTTP rendezvous endpoints. The singular `PEERLINE_RENDEZVOUS_URL` is also supported.
`PEERLINE_PKARR_BOOTSTRAP` should contain comma-separated `host:port` mainline DHT bootstrap nodes for pkarr. Leave it unset to use pkarr's default bootstrap network; setting it is mainly useful for tests, private deployments, or isolated bootstrap pools.
`PEERLINE_LIBP2P_RENDEZVOUS_PEERS` should contain comma-separated libp2p Rendezvous point multiaddrs. This optional backend is disabled unless at least one rendezvous point is configured; discovered registrations are used as libp2p route candidates.
`PEERLINE_RELAY_PEERS` should contain comma-separated libp2p relay-capable peer multiaddrs. If it is not set, Peerline tries the bootstrap peers as relay candidates. UPnP is enabled by default for home-router TCP and libp2p external address discovery; set `PEERLINE_DISABLE_UPNP=1` to turn it off.
`PEERLINE_I2P_SAM` points at the local SAM bridge used for I2P receive and send paths. Peerline publishes `.b32.i2p` WebSocket endpoints through the normal descriptor backends, preferring pkarr/mainline when the compact DHT record has room and falling back to HTTP rendezvous alongside other descriptor routes.
WebRTC direct transport ships with default Open Relay Project TURN candidates for `staticauth.openrelay.metered.ca` on ports `80` and `443`, including UDP, TCP, and TLS-style `turns` URLs. Peerline generates short-lived static-auth credentials for those defaults. Set `PEERLINE_WEBRTC_ICE_SERVERS` to a JSON array of WebRTC ICE server objects to replace the defaults; set it to an empty string to disable configured ICE servers entirely.
`PEERLINE_ALLOW_LOOPBACK_DISCOVERY=1` is mainly useful for local development and E2E tests where both peers run on the same machine.

## Current Status

- Direct IP send and receive works.
- Named discovery now publishes and resolves descriptors through pkarr/mainline, HTTP rendezvous, Kademlia records/providers, optional libp2p Rendezvous points, and mDNS.
- Receiver descriptors are packed into a compact binary pkarr announcement that keeps the signed DNS packet within the 1000-byte budget while prioritizing the most useful endpoints first.
- Route candidates include direct TCP, public tunnels, Tor onion, I2P, libp2p TCP/QUIC/DCUtR, WebRTC direct/TURN, and relay fallback.
- Files, multiple files, and folders are archived with safe relative paths, BLAKE3 integrity checks, and streaming zstd/lzma compression support.
- Receivers stay open across multiple incoming transfers, with a configurable idle auto-exit.
- Conflicts default to non-overwrite suffixes, with `--overwrite` available when replacement is intended.
- The receive side includes a modern terminal UI for identity, route state, and transfer progress.
- The workspace test suite and E2E coverage are in place.
- The repository also includes a private Cloudflare Worker rendezvous service in `services/peerline-rendezvous`.

## License

Apache-2.0.
