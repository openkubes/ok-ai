"""Exercise the packaged trust bindings and both private diagnostics listeners."""
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from jwt.algorithms import RSAAlgorithm
from starlette.testclient import TestClient

from app import app
from consumer_auth import AuthProfile, ConsumerAuth
from consumer_fixture import fixture_token, signing_key
from installation import PrivateListeners, snapshot_core


class PrivateListenerTests(unittest.TestCase):
    def test_listener_selection_ignores_headers_and_smuggled_subject(self):
        target = {"cluster": "test-a", "namespace": "test-ns", "workload": "fixture"}
        payload = dict(target, time_range="PT1H")
        key = RSAAlgorithm.to_jwk(signing_key().public_key(), as_dict=True)
        key.update(kid="offline", alg="RS256")
        issuer = {"console": "https://console.example.test", "native": "https://native.example.test"}
        auth = {name: ConsumerAuth(AuthProfile.model_validate({
            "issuer": url, "audience": name, "cluster": "test-a", "max_token_lifetime_seconds": 60,
            "jwks": {"keys": [key]}, "grants": {},
            "investigation_targets": {name: [target]},
        })) for name, url in issuer.items()}
        routed = PrivateListeners(app, auth["console"], auth["native"])

        def headers(name, subject):
            import time
            now = int(time.time())
            token = fixture_token(subject=subject, iss=issuer[name], aud=name, iat=now, exp=now + 60)
            return {"Authorization": f"Bearer {token}", "Host": "localhost:8080", "X-Forwarded-Port": "8080"}

        with TestClient(routed, base_url="https://localhost:8080") as client:
            response = client.post("/v1/investigate_workload", json=payload, headers=headers("console", "console"))
            self.assertEqual(503, response.status_code)
            self.assertEqual("provider_unavailable", response.json()["code"])

        with TestClient(routed, base_url="https://localhost:8081") as client:
            self.assertEqual(200, client.get("/readyz").status_code)
            for identity in ({}, headers("console", "console")):
                self.assertEqual(401, client.post("/v1/investigate_workload", json=payload,
                                                  headers=identity).status_code)
            response = client.post("/v1/investigate_workload", json=payload, headers=headers("native", "console"))
            self.assertEqual(403, response.status_code)
            self.assertEqual("forbidden", response.json()["code"])

        with TestClient(routed, base_url="https://localhost:9999") as client:
            self.assertEqual(503, client.get("/readyz").status_code)
            self.assertEqual(503, client.post("/v1/investigate_workload", json=payload,
                                              headers=headers("console", "console")).status_code)


class CoreSnapshotTests(unittest.TestCase):
    def test_snapshot_is_independent_of_secret_updates_and_pins_both_files(self):
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            mounted = root / "mount"
            mounted.mkdir()
            values = {"canonical.mjs": b"export const canonical = 1", "verify.mjs": b"export const verify = 1"}
            manifest = root / "core.sha256"
            for name, value in values.items():
                (mounted / name).write_bytes(value)
            lines = [f"{sha256(value).hexdigest()}  {name}\n" for name, value in values.items()]
            manifest.write_text("".join(lines))
            with patch("installation.__file__", str(root / "installation.py")):
                snapshot = snapshot_core(mounted, root)
                try:
                    (mounted / "verify.mjs").write_text("different bytes")
                    self.assertEqual(values["verify.mjs"], (snapshot / "verify.mjs").read_bytes())
                    with self.assertRaisesRegex(ValueError, "failed its published pin"):
                        snapshot_core(mounted, root)
                    manifest.write_text(lines[0])
                    with self.assertRaisesRegex(ValueError, "invalid Reasoning Core pin"):
                        snapshot_core(mounted, root)
                finally:
                    snapshot.chmod(0o700)
