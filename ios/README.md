# Peerline for iPhone and iPad

The SwiftUI app supports iOS and iPadOS 17 and later. The Rust library shares pairing, encryption, archive verification, completion acknowledgement and resumable transfers with the protocol v4 CLI. A compatible desktop release is `0.1.1-beta.3`.

## Transfer files

**iPhone to desktop.** On the desktop, open a terminal in the folder where you want to receive files and run `peerline recv` (or `npx peerline@beta recv`). On iPhone, open **Send**, enter the desktop’s name or IP and its pairing code, tap **Choose files** or **Choose folders**, select your items in Files, and tap **Send files**. The app shows success after the desktop verifies the archive and acknowledges receipt.

**Desktop to iPhone.** On iPhone, open **Receive** and tap **Start receiving**. Share the displayed name and code, or copy a direct address and the code. Allow Local Network access when iOS asks. On the desktop, use either command with the values from the phone.

```sh
peerline send <name> <code> ./file.txt ./folder
peerline send <ip:port> ./file.txt ./folder --code <code>
```

An IP without a port probes TCP ports 43117 through 43121. Use a reachable Wi-Fi or VPN address for the desktop. IPv6 endpoints with an explicit port use brackets, such as `[fd00::5]:43117`. Name pairing uses HTTP rendezvous to look up direct endpoints and still needs a reachable TCP route. Relay, hole punching, Tor, I2P, AirDrop and BLE are desktop transports in this version.

The receiver accepts multiple batches until you tap **Stop**. Each verified file appears under **Inbox** and **Files → On My iPhone/iPad → Peerline → Received**. Existing files keep their names and incoming conflicts receive a suffix. Use a file’s menu to export it or send it to another peer.

Keep the app in the foreground while waiting for a sender. On iOS 26 and later the app requests continued background time for a transfer that has started. iOS can decline or end that time. After an interruption, reopen the receiver and retry with the current pairing details and the same sender and inputs. The sender keeps staged files until the transfer succeeds or you remove them. The receiver keeps partial downloads in Application Support and reclaims expired checkpoints on later connections. [Apple’s continued processing documentation](https://developer.apple.com/documentation/backgroundtasks/performing-long-running-tasks-on-ios-and-ipados).

## Build

Use a Mac with the iOS 26 SDK or later, Xcode, and a stable Rust toolchain that supports this workspace. From the repository root run the following commands. Xcode uses the checked-in shared scheme and also runs the Rust build before building the app.

```sh
rustup target add --toolchain stable aarch64-apple-ios aarch64-apple-ios-sim x86_64-apple-ios
./ios/build-core.sh
open ios/Peerline.xcodeproj
```

Select the **Peerline** scheme and an iPhone or iPad simulator, then run. For a physical device, select your development team in **Signing & Capabilities**. The build packages the device library and universal simulator library in `ios/Frameworks/PeerlineKit.xcframework`. The generated framework stays local. After editing `ios/project.yml`, regenerate the project with `xcodegen generate --spec ios/project.yml`.

**Name service.** The official channel requires its distribution client identity. Before building, set `PEERLINE_RENDEZVOUS_CLIENT_IDENTITY_PATH` to the distribution client PEM or supply the release pipeline’s `PEERLINE_BUILD_RENDEZVOUS_CLIENT_IDENTITY_PEM_B64`. The build also recognizes the local, gitignored `.secrets/rendezvous/peerline-rendezvous-client.pem`. For a compatible self-hosted service, set `PEERLINE_RENDEZVOUS_URLS` in the Xcode scheme’s Run environment and on the desktop. A source build without official credentials supports direct IP pairing. The Receive tab reports when name registration is unavailable.

## Test against a desktop CLI

Boot a simulator, get its UUID from `xcrun simctl list devices booted`, and run the harness from the repository root with Python 3.10 or later.

```sh
python3 ios/tests/interop.py --device <simulator-uuid> --cli /path/to/peerline
```

The harness uses a separate simulator bundle ID for its test files. It drives the Files picker and the SwiftUI app, checks directory trees and SHA-256 hashes in both directions, exercises incorrect codes, and relaunches the sender and receiver during separate transfers to verify checkpoint reuse. Name lookup defaults to a local fixture. Pass `--name-service <url>` to use an actual compatible service. For a CLI in a VM, `--cli` can point to a wrapper. Use `--work-parent` for a shared folder, `--peer-host` for the VM address and `--only testDirectRoundTrip` for an IP transfer across that link.

Protocol v4 encodes native archive paths. When a Windows sender supplies backslash-separated paths and explicitly declares each parent directory, the receiver reconstructs that tree. A POSIX batch containing a directory named `a` and a separate top-level file literally named `a\b` can have the same encoding. Sending those two items in separate batches preserves the literal filename.
