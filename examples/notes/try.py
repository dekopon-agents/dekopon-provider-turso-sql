"""Run Turso commands as synthetic chat speakers against a disposable broker."""

import json
import os
import shutil
import socket
import subprocess
import tempfile
import time
import uuid
from contextlib import chdir
from pathlib import Path


def run(user, channel, *args, thread=None, rows=None, refused=None):
    """Send a broker Run frame with a socket for the component's stdout."""
    invocation = uuid.uuid4().hex
    kind = "directMessage" if channel.startswith("d") else "channel"
    request = {
        "operation": "run",
        "word": "turso",
        "argv": [{"text": a} for a in args],
        "streams": {"stdin": False},
        "sendsRemaining": 0,
        "invocation": invocation,
        "traceParent": f"00-{invocation}-{invocation[:16]}-01",
        "attestation": {
            "subjects": [f"drn:slack:user:tdemo:u{user}"],
            "agent": "notes",
            "invocation": invocation,
            "scope": {
                "transport": "demo", "kind": "slack", "trigger": "message",
                "conversation": {
                    "kind": "thread" if thread else kind,
                    "container": "tdemo", "id": channel,
                    "thread": thread or "1712345678.000100",
                },
            },
        },
    }
    body = json.dumps({"apiVersion": "dekopon.dev/broker/v1alpha2", "request": request}).encode()
    reader, writer = socket.socketpair()
    with reader, writer, socket.socket(socket.AF_UNIX) as client:
        client.settimeout(35)
        reader.settimeout(35)
        client.connect("broker.sock")
        socket.send_fds(client, [len(body).to_bytes(4, "big")], [writer.fileno()])
        writer.close()
        client.sendall(body)
        with client.makefile("rb") as reply, reader.makefile("rb") as out:
            size = int.from_bytes(reply.read(4), "big")
            if size > 65536:
                raise ValueError(f"unexpected broker reply size {size}")
            response = json.loads(reply.read(size))["response"]
            stdout = out.read(65536)
    print(user, channel, "turso", *args, "=>", end=" ")
    outcome = response.get("outcome", {})
    if refused:
        error = outcome.get("stderr", "")
        if outcome.get("status") != 127 or refused not in error or stdout:
            raise RuntimeError(f"expected refusal {refused!r}, got {response}")
        print(error.strip())
        return
    if outcome.get("result", {}).get("outcome") != "Succeeded":
        raise RuntimeError(response)
    actual = json.loads(stdout)["results"][-1]["rows"]
    if rows is not None and actual != rows:
        raise RuntimeError(f"expected {rows}, got {actual}")
    print(actual)


def exercise():
    create = "CREATE TABLE note(body TEXT)"
    read = "SELECT body FROM note"
    run("one", "done", "--team", create, "INSERT INTO note VALUES('shared')")
    run("one", "done", create, "INSERT INTO note VALUES('personal')")
    run("two", "dtwo", create, "INSERT INTO note VALUES('second')")
    run("one", "cnotes", "--channel", create, "INSERT INTO note VALUES('channel')")

    run("two", "dtwo", "--team", read, rows=[["shared"]])
    run("one", "cother", "--team", read, rows=[["shared"]])
    run("one", "done", read, rows=[["personal"]])
    run("two", "dtwo", read, rows=[["second"]])
    run("two", "cnotes", "--channel", read, thread="1712345679.000200", rows=[["channel"]])

    run("guest", "dguest", "SELECT 1", rows=[[1]])
    run("guest", "dguest", "--team", read, refused="turso.team-exec isn't granted")
    run("guest", "cnotes", "--channel", read, refused="nothing in turso is granted")
    run("one", "cother", "--channel", read, refused="turso.channel-exec isn't granted")
    run("one", "cother", read, refused="turso.exec isn't granted")
    run("one", "cnotes", "--team", read, refused="turso.team-exec isn't granted")
    run("one", "cnotes", read, refused="turso.exec isn't granted")


def main():
    source = Path(__file__).resolve().parent
    os.umask(0o077)
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        shutil.copyfile("turso-sql-provider.wasm", root / "turso-sql-provider.wasm")
        shutil.copyfile(source / "policies.cedar", root / "policies.cedar")
        config = (source / "broker.yaml").read_text()
        (root / "broker.yaml").write_text(config.replace("uid: 1000", f"uid: {os.getuid()}"))
        with chdir(root):
            serve({"PATH": os.environ["PATH"], "TMPDIR": str(root)})


def serve(env):
    subprocess.run(
        ["dekopon-brokerd", "check", "--materialized", "broker.yaml"],
        env=env, check=True, timeout=90,
    )
    broker = subprocess.Popen(
        ["dekopon-brokerd", "--config", "broker.yaml"], env=env, stdout=subprocess.DEVNULL
    )
    try:
        deadline = time.monotonic() + 90
        while not Path("broker.sock").is_socket():
            if broker.poll() is not None or time.monotonic() >= deadline:
                raise RuntimeError("broker did not start")
            time.sleep(0.05)
        exercise()
    finally:
        broker.terminate()
        try:
            broker.wait(timeout=30)
        except subprocess.TimeoutExpired:
            broker.kill()
            broker.wait()
            raise


if __name__ == "__main__":
    main()
