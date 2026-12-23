#!/bin/bash
# Build device arm64 and both simulator architectures as a Swift-importable library.
set -euo pipefail
ios_dir="$(cd "$(dirname "$0")" && pwd)"
repo="$(dirname "$ios_dir")"
cd "$repo"
export PATH="$HOME/.cargo/bin:/opt/homebrew/bin:/usr/local/bin:$PATH"
# Xcode exports the selected destination's compiler and SDK. Cargo builds for two
# SDKs here and lets each native dependency select the matching xcrun toolchain.
unset SDKROOT CC CXX CFLAGS CXXFLAGS LDFLAGS LIBRARY_PATH CPATH MACOSX_DEPLOYMENT_TARGET
export IPHONEOS_DEPLOYMENT_TARGET=17.0
export RUSTC="$(rustup which --toolchain stable rustc)"
export CARGO_TARGET_DIR="${PEERLINE_IOS_TARGET_DIR:-$repo/target/ios}"
mkdir -p "$ios_dir/Frameworks"
lock="$ios_dir/Frameworks/.build.lock"
while ! /usr/bin/shlock -p "$$" -f "$lock"; do sleep 1; done
temp=""
trap '[[ -z "$temp" ]] || rm -rf "$temp"; rm -f "$lock"' EXIT
pem="${PEERLINE_RENDEZVOUS_CLIENT_IDENTITY_PATH:-$repo/.secrets/rendezvous/peerline-rendezvous-client.pem}"
if [[ -z "${PEERLINE_BUILD_RENDEZVOUS_CLIENT_IDENTITY_PEM:-}${PEERLINE_BUILD_RENDEZVOUS_CLIENT_IDENTITY_PEM_B64:-}" && -r "$pem" ]]; then
    PEERLINE_BUILD_RENDEZVOUS_CLIENT_IDENTITY_PEM="$(cat "$pem")"
    export PEERLINE_BUILD_RENDEZVOUS_CLIENT_IDENTITY_PEM
fi
rustup run stable cargo build --locked --release -p peerline-mobile \
    --target aarch64-apple-ios --target aarch64-apple-ios-sim --target x86_64-apple-ios
device_lib="$CARGO_TARGET_DIR/aarch64-apple-ios/release/libpeerline_mobile.a"
arm_sim="$CARGO_TARGET_DIR/aarch64-apple-ios-sim/release/libpeerline_mobile.a"
intel_sim="$CARGO_TARGET_DIR/x86_64-apple-ios/release/libpeerline_mobile.a"
output="$ios_dir/Frameworks/PeerlineKit.xcframework"
stamp="$output/Info.plist"
if [[ -f "$stamp" && "$stamp" -nt "$device_lib" && "$stamp" -nt "$arm_sim" && "$stamp" -nt "$intel_sim" &&
      "$stamp" -nt "$ios_dir/Bridge/peerline_mobile.h" && "$stamp" -nt "$ios_dir/Bridge/module.modulemap" ]]; then
    exit 0
fi
temp="$(mktemp -d "$ios_dir/Frameworks/.kit-XXXXXXXX")"
sim_lib="$temp/libpeerline_mobile.a"
xcrun lipo -create "$arm_sim" "$intel_sim" -output "$sim_lib"
xcodebuild -create-xcframework -library "$device_lib" -headers "$ios_dir/Bridge" \
    -library "$sim_lib" -headers "$ios_dir/Bridge" -output "$temp/PeerlineKit.xcframework"
# Replace only after both platforms and headers have been packaged successfully.
rm -rf "$output"
mv "$temp/PeerlineKit.xcframework" "$output"
