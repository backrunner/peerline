#!/usr/bin/env python3
"""Run native iOS UI tests against a desktop Peerline v4 executable."""
import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import plistlib
import re
import secrets
import shutil
import subprocess
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

from resume_fixture import ResumeFixture, SenderResumeFixture

IOS = Path(__file__).resolve().parents[1]
TEST_APP = "dev.peerline.ios.interop"


def wait_for(description, read, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = read()
        if value:
            return value
        time.sleep(0.1)
    raise RuntimeError(f"Timed out waiting for {description}")


def tree(root):
    if not root.is_dir():
        raise RuntimeError(f"Missing output folder {root.name}")
    return {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest() if p.is_file() else "directory"
            for p in root.rglob("*")}


class Desktop:
    def __init__(self, cli, directory, host, device):
        self.cli = str(cli)
        self.directory = directory
        self.host = host
        self.device = device
        self.receiver = None
        self.resume = None
        self.delivered = []
        self.output = directory / "output"
        self.output.mkdir()
        self.env = {
            **os.environ, "PEERLINE_DISABLE_MDNS": "1", "PEERLINE_BOOTSTRAP": "", "PEERLINE_RELAY_PEERS": "",
            "PEERLINE_PKARR_BOOTSTRAP": "127.0.0.1:1", "PEERLINE_WEBRTC_ICE_SERVERS": "[]",
            "PEERLINE_DISABLE_TOR": "1", "PEERLINE_DISABLE_I2P": "1", "PEERLINE_DISABLE_UPNP": "1",
            "PEERLINE_DISABLE_NATPMP_PCP": "1",
        }

    def inbox(self):
        path = subprocess.check_output(["xcrun", "simctl", "get_app_container", self.device, TEST_APP, "data"], text=True)
        return Path(path.strip()) / "Documents/Received"

    def close(self):
        if self.resume:
            self.resume.close()
            self.resume = None
        if self.receiver:
            self.receiver.terminate()
            try:
                self.receiver.wait(5)
            except subprocess.TimeoutExpired:
                self.receiver.kill()
                self.receiver.wait()
            self.receiver = None

    def cleanup(self):
        self.close()
        for path in self.delivered:
            if path.is_dir():
                shutil.rmtree(path)
            else:
                path.unlink(missing_ok=True)

    def round_trip(self, info):
        self.close()
        root = self.directory / ("Peerline-" + secrets.token_hex(4))
        (root / "子目录").mkdir(parents=True)
        (root / "empty-folder").mkdir()
        (root / "zero.bin").touch()
        (root / "子目录" / "资料.txt").write_text("Peerline 双向传输\n")
        (root / "sample.bin").write_bytes(os.urandom(2 * 1024 * 1024 + 73))
        received = self.inbox() / root.name
        if received.exists():
            raise RuntimeError("Fixture name collision")
        self.delivered.append(received)
        named = info["mode"] == "name"
        destination = info["name"] if named else info["address"]

        def send(code):
            args = [destination, code, str(root)] if named else [destination, str(root), "--code", code]
            return subprocess.run([self.cli, "send", *args, "--retry-attempts", "1"],
                                  cwd=self.directory, env=self.env, capture_output=True, text=True, timeout=35)

        if not named and send("wrong-peerline-code").returncode == 0:
            raise RuntimeError("Receiver accepted an incorrect code")
        sent = send(info["code"])
        if sent.returncode:
            raise RuntimeError(f"CLI sender failed: {sent.stderr[-600:]}")
        if tree(root) != tree(received):
            raise RuntimeError("Simulator inbox differs from the input")

        peer = self.start_receiver()
        return {"root": root.name, "target": peer["name"] if named else peer["address"], "code": peer["code"]}

    def start_receiver(self):
        code = secrets.token_hex(8)
        name = "desktop-" + secrets.token_hex(3)
        log = self.directory / "receiver.log"
        with log.open("w") as out:
            self.receiver = subprocess.Popen([self.cli, "recv", name, code, "--no-tui", "--port", "0"],
                                             cwd=self.output, env=self.env, stdout=out, stderr=subprocess.STDOUT)
        match = wait_for("desktop listener", lambda: re.search(r"direct: 0\.0\.0\.0:(\d+)", log.read_text(errors="replace")))
        return {"name": name, "address": f"{self.host}:{match[1]}", "code": code}

    def verify(self, root):
        if not re.fullmatch(r"Peerline-[a-f0-9]{8}", root):
            raise ValueError("Invalid fixture name")
        if tree(self.directory / root) != tree(self.output / root):
            raise RuntimeError("Returned directory or file hashes differ")
        print(f"Verified CLI → iOS inbox → CLI, including directory tree and SHA-256 ({root}).", flush=True)
        self.close()


def handler(desktop, token):
    records = {}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def reply(self, code, obj):
            data = json.dumps(obj).encode()
            self.send_response(code)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def namespace(self):
            path = urlsplit(self.path).path
            if not re.fullmatch(r"/v1/namespaces/[a-f0-9]{64}/registrations", path):
                raise ValueError("Invalid namespace")
            return path

        def do_POST(self):
            try:
                data = json.loads(self.rfile.read(int(self.headers["content-length"])))
                if self.path.startswith("/test/"):
                    if not secrets.compare_digest(self.headers.get("X-Test-Token", ""), token):
                        return self.reply(403, {})
                    if self.path == "/test/round-trip":
                        return self.reply(200, desktop.round_trip(data))
                    if self.path == "/test/picker":
                        desktop.close()
                        desktop.resume = SenderResumeFixture(desktop)
                        return self.reply(200, desktop.resume.prepare())
                    if self.path == "/test/sender-checkpoint":
                        desktop.resume.wait_for_checkpoint()
                        return self.reply(200, {})
                    if self.path == "/test/sender-retry":
                        return self.reply(200, desktop.resume.retry())
                    if self.path == "/test/sender-verify":
                        desktop.resume.verify()
                        desktop.close()
                        return self.reply(200, {})
                    if self.path == "/test/interrupt":
                        desktop.resume = ResumeFixture(desktop, desktop.inbox())
                        desktop.resume.interrupt(data)
                        return self.reply(200, {})
                    if self.path == "/test/retry":
                        desktop.resume.retry(data)
                        desktop.close()
                        return self.reply(200, {})
                    if self.path == "/test/verify":
                        desktop.verify(data["root"])
                        return self.reply(200, {})
                    return self.reply(404, {})
                record = {"sequence": 1, "expires_unix_ms": int(time.time()*1000) + 120000,
                          "descriptor": data["descriptor"]}
                records[self.namespace()] = record
                self.reply(201, {"cookie": 1, "record": record})
            except Exception as error:
                self.reply(500, {"error": str(error)})

        def do_GET(self):
            record = records.get(self.namespace())
            self.reply(200, {"cookie": 1, "records": [record] if record else []})

        def do_DELETE(self):
            removed = records.pop(self.namespace(), None)
            self.reply(200, {"removed": int(removed is not None)})

    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--device", required=True, help="Booted iOS simulator UUID")
    parser.add_argument("--cli", type=Path, required=True, help="Desktop CLI or executable wrapper")
    parser.add_argument("--peer-host", default="127.0.0.1", help="CLI receiver address visible to the simulator")
    parser.add_argument("--work-parent", type=Path, help="Parent directory for a fixture shared with a VM")
    parser.add_argument("--name-service", help="Use a specific rendezvous service instead of the local fixture")
    parser.add_argument("--only", choices=["testDirectRoundTrip", "testNamedRoundTrip", "testReceiverLifecycle",
                                          "testReceiveResume", "testFilesPickerSendResume"])
    args = parser.parse_args()
    derived = IOS / "build/Interop" / args.device
    destination = ["-destination", "id=" + args.device, "-parallel-testing-enabled", "NO"]
    subprocess.run(["xcodebuild", "-project", str(IOS / "Peerline.xcodeproj"), "-scheme", "Peerline",
                    "-derivedDataPath", str(derived), *destination, f"PEERLINE_BUNDLE_ID={TEST_APP}", "build-for-testing"], check=True)
    # Reset just the interop app. The regular Peerline installation may have a user's pending files.
    if subprocess.run(["xcrun", "simctl", "get_app_container", args.device, TEST_APP],
                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0:
        subprocess.run(["xcrun", "simctl", "uninstall", args.device, TEST_APP], check=True)
    products = derived / "Build/Products"
    original = max(products.glob("Peerline_*.xctestrun"), key=lambda p: p.stat().st_mtime)
    with tempfile.TemporaryDirectory(prefix="peerline-ui-", dir=args.work_parent) as temp, contextlib.ExitStack() as cleanup:
        desktop = Desktop(args.cli.resolve(), Path(temp), args.peer_host, args.device)
        cleanup.callback(desktop.cleanup)
        token = secrets.token_hex(24)
        service = ThreadingHTTPServer(("127.0.0.1", 0), handler(desktop, token))
        cleanup.callback(service.server_close)
        threading.Thread(target=service.serve_forever, daemon=True).start()
        cleanup.callback(service.shutdown)
        url = f"http://127.0.0.1:{service.server_port}"
        desktop.env["PEERLINE_RENDEZVOUS_URLS"] = args.name_service or url
        config = plistlib.loads(original.read_bytes())
        if "TestConfigurations" in config:
            targets = [target for suite in config["TestConfigurations"] for target in suite["TestTargets"]]
        else:
            targets = [config["PeerlineUITests"]]
        for target in targets:
            target.setdefault("EnvironmentVariables", {}).update(PEERLINE_TEST_COORDINATOR=url, PEERLINE_TEST_TOKEN=token,
                                                                   PEERLINE_TEST_RENDEZVOUS=args.name_service or url)
        with tempfile.NamedTemporaryFile(dir=products, suffix=".xctestrun") as adjusted:
            plistlib.dump(config, adjusted)
            adjusted.flush()
            cmd = ["xcodebuild", "-xctestrun", adjusted.name, *destination, "test-without-building"]
            if args.only:
                cmd.append("-only-testing:PeerlineUITests/TransferTests/" + args.only)
            subprocess.run(cmd, check=True)


if __name__ == "__main__":
    main()
