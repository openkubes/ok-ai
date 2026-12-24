"""Run the packaged dual-socket HTTPS server with fenced, disposable Kind inputs."""
import argparse
import json
from pathlib import Path
import signal
import ssl
import subprocess
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import HTTPSHandler, ProxyHandler, Request, build_opener

import jwt


def smoke(source, ca):
    # The fixture has no model grant, provider credential for hosted inference,
    # or Kubernetes API access. Bind only loopback for this test.
    child = subprocess.Popen(
        [sys.executable, "-c", "from installation import serve; from pathlib import Path;"
         "import sys; serve(Path(sys.argv[1]), Path(sys.argv[2]), '127.0.0.1')",
         str(source), str(source.parent / "smoke-epoch")],
        start_new_session=True,
    )
    opener = build_opener(ProxyHandler({}), HTTPSHandler(context=ssl.create_default_context(cafile=str(ca))))

    def request(port, path, body=None, token=None):
        data = json.dumps(body).encode() if body else None
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = "Bearer " + token
        try:
            with opener.open(Request(f"https://127.0.0.1:{port}{path}", data=data, headers=headers), timeout=2) as reply:
                return reply.status, json.load(reply)
        except HTTPError as reply:
            with reply:
                return reply.status, json.load(reply)

    try:
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline and child.poll() is None:
            try:
                if all(request(port, "/readyz")[0] == 200 for port in (8080, 8081)):
                    break
            except URLError:
                time.sleep(0.1)
        else:
            raise RuntimeError("The packaged dual-socket HTTPS facade did not start")

        for name, peer, port, other_port in (("console", "native", 8080, 8081), ("native", "console", 8081, 8080)):
            profile = json.loads((source / f"config/{name}.json").read_text())
            subject, targets = next(iter(profile["investigation_targets"].items()))
            body = {**targets[0], "time_range": "PT1H"}
            other = json.loads((source / f"config/{peer}.json").read_text())["cluster"]
            for lifetime, target, destination, expected in (
                (60, body, port, (403, "model_release_closed")),
                (60, {**body, "cluster": other}, port, (403, "forbidden")),
                (60, body, other_port, (401, "unauthorized")),
                (0, body, port, (401, "unauthorized")),
            ):
                now = int(time.time())
                token = jwt.encode(
                    {"iss": profile["issuer"], "aud": profile["audience"], "sub": subject,
                     "iat": now, "exp": now + lifetime},
                    (source.parent / f"{name}-test.key").read_bytes(),
                    algorithm="RS256", headers={"kid": name, "typ": "at+jwt"},
                )
                status, result = request(destination, "/v1/investigate_workload", target, token)
                if (status, result.get("code")) != expected:
                    raise AssertionError(f"{name}: expected {expected}, got {(status, result.get('code'))}")
        print("Dual HTTPS listeners: readiness, closed model release, cross-cluster, wrong listener and expiry passed.")
    finally:
        if child.poll() is None:
            import os
            os.killpg(child.pid, signal.SIGTERM)
            try:
                child.wait(timeout=3)
            except subprocess.TimeoutExpired:
                os.killpg(child.pid, signal.SIGKILL)
                child.wait(timeout=3)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fixture", type=Path)
    parser.add_argument("ca", type=Path)
    args = parser.parse_args()
    smoke(args.fixture, args.ca)
