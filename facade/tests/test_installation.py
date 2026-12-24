"""Exercise both private listeners through the actual ADR-021 request pipeline."""
import unittest

from starlette.testclient import TestClient

from app import app
from consumer_fixture import SUBJECT, fixture_auth, fixture_token
from installation import PrivateListeners


class PrivateListenerTests(unittest.TestCase):
    def test_listener_selection_ignores_request_headers_and_fails_closed(self):
        console = fixture_auth("test-a", "test-ns")
        native = fixture_auth("test-b", "test-ns")
        routed = PrivateListeners(app, console, native)
        payload = {"cluster": "test-a", "namespace": "other", "workload": "fixture",
                   "time_range": "PT1H"}
        headers = {"Authorization": f"Bearer {fixture_token(SUBJECT)}",
                   "Host": "localhost:8080", "X-Forwarded-Port": "8080"}

        with TestClient(routed, base_url="https://localhost:8080") as client:
            response = client.post("/v1/investigate_workload", json=payload, headers=headers)
            self.assertEqual(403, response.status_code)
            self.assertEqual("forbidden", response.json()["code"])

        with TestClient(routed, base_url="https://localhost:8081") as client:
            self.assertEqual(200, client.get("/readyz").status_code)
            self.assertEqual(401, client.post("/v1/investigate_workload", json=payload).status_code)

        with TestClient(routed, base_url="https://localhost:9999") as client:
            self.assertEqual(503, client.get("/readyz").status_code)
            self.assertEqual(503, client.post("/v1/investigate_workload", json=payload,
                                              headers=headers).status_code)
