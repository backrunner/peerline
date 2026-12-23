"""Interrupt transfers in both directions and read the negotiated v5 retry offset."""
import json
import os
from pathlib import Path
import socket
import subprocess
import threading
import time


def checkpoint(root, logical_bytes):
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        for path in root.rglob("metadata.json"):
            meta = json.loads(path.read_bytes())
            if meta["logical_bytes"] == logical_bytes and meta["received_bytes"] >= 8 * 1024 * 1024:
                return meta["received_bytes"]
        time.sleep(0.1)
    raise RuntimeError("Receiver did not publish a durable checkpoint")


class Forwarder:
    def __init__(self, address, pause):
        self.offset = None
        self.closed = threading.Event()
        self.server = socket.create_server(("127.0.0.1", 0))
        self.port = self.server.getsockname()[1]
        host, port = address.rsplit(":", 1)
        self.destination = (host.strip("[]"), int(port))
        self.pause = pause
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def close(self):
        self.closed.set()
        try:
            self.server.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.server.close()
        self.thread.join(timeout=3)

    def run(self):
        with self.server:
            # A sender may still be choosing its source in the system Files picker.
            self.server.settimeout(120)
            try:
                client, _ = self.server.accept()
            except OSError:
                return
        with client, socket.create_connection(self.destination, timeout=10) as receiver:
            receiver.settimeout(None)

            def copy(src, dst, from_receiver):
                count = 0
                prefix = bytearray()
                try:
                    while data := src.recv(65536):
                        if from_receiver and self.offset is None:
                            prefix.extend(data)
                            # First v5 ServerIntro: u32 frame length, postcard enum,
                            # version and unsigned LEB128 resume_offset.
                            if len(prefix) >= 7 and len(prefix) >= 4 + int.from_bytes(prefix[:4], "big"):
                                if prefix[4:6] != bytes((1, 5)):
                                    raise ValueError("Unexpected receiver intro")
                                offset = 0
                                for index, byte in enumerate(prefix[6:16]):
                                    offset |= (byte & 127) << (7 * index)
                                    if byte < 128:
                                        self.offset = offset
                                        break
                        dst.sendall(data)
                        count += len(data)
                        if self.pause and not from_receiver and count >= 9 * 1024 * 1024:
                            self.closed.wait(timeout=50)
                            break
                except OSError:
                    pass
                finally:
                    for sock in (src, dst):
                        try:
                            sock.shutdown(socket.SHUT_RDWR)
                        except OSError:
                            pass
                    self.closed.set()

            upload = threading.Thread(target=copy, args=(client, receiver, False), daemon=True)
            upload.start()
            copy(receiver, client, True)
            upload.join(timeout=3)


class ResumeFixture:
    def __init__(self, desktop, inbox):
        self.desktop = desktop
        self.inbox = inbox
        self.source = desktop.directory / ("resume-" + os.urandom(4).hex() + ".bin")
        self.source.write_bytes(os.urandom(16 * 1024 * 1024 + 19))
        received = inbox / self.source.name
        if received.exists():
            raise RuntimeError("Fixture name collision")
        desktop.delivered.append(received)
        self.process = None
        self.forwarder = None
        self.saved = 0

    def attempt(self, pairing, pause):
        self.forwarder = Forwarder(pairing["address"], pause)
        self.process = subprocess.Popen([
            self.desktop.cli, "send", f"127.0.0.1:{self.forwarder.port}", str(self.source),
            "--code", pairing["code"], "--compression", "none", "--retry-attempts", "1",
        ], cwd=self.desktop.directory, env=self.desktop.env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)

    def interrupt(self, pairing):
        self.attempt(pairing, True)
        checkpoints = self.inbox.parents[1] / "Library/Application Support/Incoming/.peerline-resume"
        self.saved = checkpoint(checkpoints, self.source.stat().st_size)
        assert self.forwarder.offset == 0

    def retry(self, pairing):
        self.process.wait(timeout=12)
        assert self.process.returncode != 0 and not (self.inbox / self.source.name).exists()
        self.forwarder.close()
        self.attempt(pairing, False)
        _, error = self.process.communicate(timeout=40)
        if self.process.returncode:
            raise RuntimeError(error.decode()[-400:])
        assert self.forwarder.offset == self.saved > 0, "Retry did not use the published offset"
        assert (self.inbox / self.source.name).read_bytes() == self.source.read_bytes()
        print(f"Verified receiver relaunch at {self.saved} bytes and full file equality.", flush=True)

    def close(self):
        if self.process and self.process.poll() is None:
            self.process.kill()
            self.process.wait()
        if self.forwarder:
            self.forwarder.close()


class SenderResumeFixture:
    def __init__(self, desktop):
        self.desktop = desktop
        groups = subprocess.check_output(
            ["xcrun", "simctl", "get_app_container", desktop.device, "com.apple.DocumentsApp", "groups"], text=True
        )
        local = dict(line.split("\t", 1) for line in groups.splitlines())["group.com.apple.FileProvider.LocalStorage"]
        folder = Path(local) / "File Provider Storage"
        token = os.urandom(4).hex()
        self.payload = folder / f"Payload-{token}.bin"
        self.empty = folder / f"Empty-{token}.txt"
        self.folder = folder / f"Folder-{token}"
        self.leaf = self.folder / "子目录" / "资料.txt"
        self.forwarder = None
        self.saved = 0

    def prepare(self):
        for path in (self.payload, self.empty):
            path.touch(exist_ok=False)
            self.desktop.delivered.append(path)
        self.folder.mkdir()
        self.desktop.delivered.append(self.folder)
        self.leaf.parent.mkdir()
        self.leaf.write_text("Peerline 文件夹\n")
        (self.folder / "empty").mkdir()
        self.payload.write_bytes(os.urandom(16 * 1024 * 1024 + 19))
        self.peer = self.desktop.start_receiver()
        self.forwarder = Forwarder(self.peer["address"], True)
        return {"payload": self.payload.name, "empty": self.empty.name, "folder": self.folder.name,
                "target": f"127.0.0.1:{self.forwarder.port}", "code": self.peer["code"]}

    def wait_for_checkpoint(self):
        size = self.payload.stat().st_size + self.leaf.stat().st_size
        self.saved = checkpoint(self.desktop.output / ".peerline-resume", size)
        assert self.forwarder.offset == 0

    def retry(self):
        self.forwarder.close()
        self.forwarder = Forwarder(self.peer["address"], False)
        return {"target": f"127.0.0.1:{self.forwarder.port}", "code": self.peer["code"]}

    def verify(self):
        assert self.forwarder.offset == self.saved > 0, "Relaunched sender restarted from zero"
        for source in (self.payload, self.empty):
            assert (self.desktop.output / source.name).read_bytes() == source.read_bytes()
        assert (self.desktop.output / self.leaf.relative_to(self.folder.parent)).read_bytes() == self.leaf.read_bytes()
        assert (self.desktop.output / self.folder.name / "empty").is_dir()
        print(f"Verified Files picker for files and folders, sender relaunch at {self.saved} bytes, and full file equality.", flush=True)

    def close(self):
        if self.forwarder:
            self.forwarder.close()
