from datetime import datetime, timedelta, timezone
import unittest
from unittest.mock import AsyncMock, Mock, patch

from fastapi.testclient import TestClient

from app import TimeWindow, app
from consumer_fixture import SUBJECT, fixture_auth, fixture_token
from holmes_trial import ABSTENTION, Capture, HolmesWorkloadTrial

from producer_signals import RegisteredResource, memory_evidence


class DevelopmentMemoryEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.target = "okai-wp06-a", "okai-diagnostics-synthetic", "wp14-metrics"
        self.enrollment = RegisteredResource("Deployment", "deploy-uid", synthetic_memory=True)
        self.now = datetime(2026, 12, 24, 12, tzinfo=timezone.utc)
        self.snapshot = {"pods": [{"name": "wp14-metrics-pod", "uid": "pod-uid",
                                  "containers": [{"name": "fixture", "state": "running"}]}]}
        self.row = {"status": "observed", "source": "prometheus-development-unverified",
                    "unit": "bytes", "namespace": self.target[1], "deployment": self.target[2],
                    "deploymentUid": self.enrollment.uid, "pod": "wp14-metrics-pod", "podUid": "pod-uid",
                    "container": "fixture", "high": True, "low": True, "sampleCount": 2,
                    "firstAt": (self.now - timedelta(seconds=22)).isoformat(),
                    "lastAt": (self.now - timedelta(seconds=2)).isoformat()}

    def references(self, row):
        return memory_evidence(self.target, self.enrollment, self.snapshot, row, self.now - timedelta(hours=1), self.now)

    def test_elevated_and_lower_samples_have_separate_partial_references(self):
        refs = self.references(self.row)
        self.assertEqual([ref.id for ref in refs], ["wp14-memory-support", "wp14-memory-counter"])
        self.assertTrue(all(ref.status == "partial" and "unqualified" in ref.reason for ref in refs))

    def test_wrong_units_identity_freshness_or_coverage_cannot_support(self):
        for fields, expected in (
            ({"unit": "MiB"}, "unavailable"), ({"podUid": "other"}, "unavailable"),
            ({"lastAt": (self.now - timedelta(seconds=50)).isoformat()}, "partial"),
            ({"sampleCount": 1}, "partial"), ({"high": 1}, "partial"),
        ):
            with self.subTest(fields=fields):
                gap, = self.references({**self.row, **fields})
                self.assertEqual((gap.id, gap.status), ("wp14-memory-gap", expected))

    def test_contract_flow_abstains_and_keeps_model_closed(self):
        grant = (SUBJECT, self.target, "PT1H")
        collect = AsyncMock(return_value=Capture(TimeWindow(start=self.now - timedelta(hours=1), end=self.now),
                                                  (), self.references(self.row)))
        propose = AsyncMock()
        trial = HolmesWorkloadTrial(target_grants=[grant], release_grants=[grant],
                                    collect=collect, propose=propose, verify=AsyncMock())
        headers = {"Authorization": f"Bearer {fixture_token()}"}
        body = dict(zip(("cluster", "namespace", "workload"), self.target))
        auth = fixture_auth(self.target[0], self.target[1])
        with patch.object(app.state, "consumer_auth", auth), patch.object(
                app.state, "wp02_evaluation_trial", trial, create=True), patch(
                "holmes_trial.release_packet", side_effect=AssertionError("Development evidence cannot be released")
        ), TestClient(app) as client:
            response = client.post("/v1/investigate_workload", json={**body, "cluster": "okai-wp06-b"}, headers=headers)
            self.assertEqual(response.status_code, 403)
            collect.assert_not_awaited()
            response = client.post("/v1/investigate_workload", json=body, headers=headers)
            self.assertEqual(response.status_code, 200, response.text)
            self.assertEqual(response.json()["summary"], ABSTENTION)
            self.assertFalse(response.json()["probable_causes"])
            self.assertEqual([ref["id"] for ref in response.json()["evidence"]],
                             ["wp14-memory-support", "wp14-memory-counter"])
            trial.live_release = Mock()
            response = client.post("/v1/investigate_workload", json=body, headers=headers)
            self.assertEqual(response.status_code, 403)
            self.assertFalse(any(call.kwargs.get("spend") for call in trial.live_release.check.call_args_list))
            propose.assert_not_awaited()
