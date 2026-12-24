from dataclasses import replace
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import asyncio
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import AsyncMock, Mock, patch

from fastapi import HTTPException, Request
from fastapi.testclient import TestClient

from app import InvestigateWorkloadInput, app
from consumer_fixture import SUBJECT, fixture_auth, fixture_token
from holmes_trial import ABSTENTION, RECORDED_HISTORY_SOURCE, HolmesWorkloadTrial, release_packet, verifier
from recorded_history import TARGET, RecordedHistory

FIXTURE = Path(__file__).with_name("fixtures") / "historical-producer-synthetic.json"
DIGEST = "a0546ffc7e7243bd9221275162d3e1a4b14885c15f3b6eaa014cda58627079a5"
NOW = datetime(2026, 12, 24, 12, tzinfo=timezone.utc)
ENROLLMENT = {
    "cluster_uid": "synthetic-cluster-uid",
    "namespace_uid": "synthetic-namespace-uid",
    "deployment_uid": "synthetic-deployment-uid",
}
BODY = dict(zip(("cluster", "namespace", "workload"), TARGET), time_range="PT5M")
WINDOW = timedelta(minutes=5)
GRANT = (SUBJECT, TARGET, "PT5M")
URL = "/v1/investigate_workload"


def collector(path=FIXTURE, digest=DIGEST, *, now=NOW):
    return RecordedHistory(path, digest, **ENROLLMENT, now=lambda: now)


def pinned_verifier():
    return verifier(os.getenv("WP02_NODE", "node"), os.environ["WP02_CORE"], source=RECORDED_HISTORY_SOURCE,
                    event_identity=lambda _: (ENROLLMENT["cluster_uid"], ENROLLMENT["deployment_uid"]))


def trial(collect, verify):
    return HolmesWorkloadTrial(
        target_grants=[GRANT], release_grants=[], collect=collect, verify=verify,
        propose=AsyncMock(side_effect=AssertionError("Recorded history must not invoke a proposer")),
        recorded_history=True,
    )


class RecordedHistoryTests(unittest.IsolatedAsyncioTestCase):
    async def test_pins_existing_inventory_and_typed_event_shape(self):
        capture = await collector()(TARGET, "PT5M", WINDOW)
        self.assertEqual([item.id for item in capture.observations],
                         ["wp14-history-fault", "wp14-history-event", "wp14-history-recovery"])
        earlier, event, later = capture.observations
        self.assertEqual(event.event_provenance["involved_object_uid"], earlier.history_provenance["pod_uid"])
        self.assertNotEqual(earlier.history_provenance["pod_uid"], later.history_provenance["pod_uid"])
        self.assertLess(capture.window.start, earlier.collected_at)
        self.assertEqual(capture.window.end, later.collected_at)
        self.assertEqual(capture.incomplete_evidence[0].status, "unavailable")
        with self.assertRaises(ValueError):
            release_packet(TARGET, capture)
        with self.assertRaises(ValueError):
            await collector()((TARGET[0], TARGET[1], "different"), "PT5M", WINDOW)

    async def test_changed_bytes_expiry_and_oversized_interval_return_gap(self):
        for changed, query, duration in (
            (collector(digest="0" * 64), "PT5M", WINDOW),
            (collector(now=NOW + timedelta(minutes=20)), "PT5M", WINDOW),
            (collector(), "P730D", timedelta(days=730)),
        ):
            with self.subTest(query=query):
                result = await changed(TARGET, query, duration)
                self.assertFalse(result.observations)
                self.assertEqual(result.incomplete_evidence[0].status, "unavailable")
                self.assertEqual(result.window.start, result.window.end)
                with self.assertRaises(ValueError):
                    release_packet(TARGET, result)

    async def altered_capture(self, alter):
        fixture = json.loads(FIXTURE.read_bytes())
        alter(fixture["captures"])
        with TemporaryDirectory() as directory:
            path = Path(directory) / "modified.json"
            payload = json.dumps(fixture).encode()
            path.write_bytes(payload)
            return await collector(path, sha256(payload).hexdigest())(TARGET, "PT5M", WINDOW)

    async def test_replacement_namespace_workload_and_replayed_event_are_rejected(self):
        def item(captures, index):
            return captures[index]["workloadInventory"]["deployments"][0]

        alterations = [
            lambda captures: captures.reverse(),
            lambda captures: captures[1].update(namespaceUid="replacement-namespace-uid"),
            lambda captures: captures[1]["clusterIdentity"].update(kubeSystemUid="foreign-cluster"),
            lambda captures: item(captures, 1).update(uid="replacement-deployment-uid"),
            lambda captures: item(captures, 1)["pods"][0].update(replicaSetUid="foreign-owner-uid"),
            lambda captures: item(captures, 1)["pods"][0].update(events=item(captures, 0)["pods"][0]["events"]),
            lambda captures: captures[1]["workloadInventory"].update(observedAt="2026-12-24T12:01:00Z"),
        ]
        for alter in alterations:
            with self.subTest(alter=alter):
                result = await self.altered_capture(alter)
                self.assertFalse(result.observations)
                self.assertEqual(result.incomplete_evidence[0].status, "unavailable")

    @unittest.skipUnless(os.getenv("WP02_CORE"), "Requires the pinned Reasoning Core")
    async def test_missing_event_foreign_event_and_tampered_capture_cannot_support(self):
        verify = pinned_verifier()
        for change in (
            lambda events: events.clear(),
            lambda events: events[0].update(involvedObjectUid="wrong-pod"),
            lambda events: events[0].update(observedAt="2026-12-24T11:58:31Z"),
        ):
            result = await self.altered_capture(
                lambda captures: change(captures[0]["workloadInventory"]["deployments"][0]["pods"][0]["events"]))
            self.assertEqual([item.id for item in result.observations], ["wp14-history-fault", "wp14-history-recovery"])
            self.assertIsNone(await verify(TARGET, result, "recorded_history"))
        capture = await collector()(TARGET, "PT5M", WINDOW)
        earlier = capture.observations[0]
        changed = replace(earlier, history_provenance={**earlier.history_provenance, "pod_uid": "tampered-pod"})
        with self.assertRaises(ValueError):
            await verify(TARGET, replace(capture, observations=(changed, *capture.observations[1:])), "recorded_history")

    @unittest.skipUnless(os.getenv("WP02_CORE"), "Requires the pinned Reasoning Core")
    async def test_still_faulty_later_capture_does_not_create_counter_evidence(self):
        def still_faulty(captures):
            item = captures[1]["workloadInventory"]["deployments"][0]
            item["readyReplicas"] = 0
            item["pods"][0]["containers"][0].update(state="waiting", reason="ImagePullBackOff", ready=False)

        result = await self.altered_capture(still_faulty)
        self.assertEqual(len(result.observations), 3)
        self.assertEqual(result.observations[-1].facts, {"recorded_recovery": False})
        self.assertIsNone(await pinned_verifier()(TARGET, result, "recorded_history"))

    async def test_disconnect_cancels_pending_history_before_verification(self):
        started, stopped, disconnect = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def collect(*_):
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                stopped.set()

        async def receive():
            await disconnect.wait()
            return {"type": "http.disconnect"}

        verify = AsyncMock()
        profile = trial(collect, verify)
        request = Request({"type": "http", "state": {"invocation_id": "history-cancel", "consumer_id": SUBJECT,
                                                   "consumer_auth": fixture_auth(*TARGET[:2])}}, receive)
        pending = asyncio.create_task(profile.investigate(request, InvestigateWorkloadInput(**BODY), WINDOW))
        await asyncio.wait_for(started.wait(), 2)
        disconnect.set()
        with self.assertRaises(HTTPException) as raised:
            await asyncio.wait_for(pending, 2)
        self.assertEqual(raised.exception.status_code, 503)
        self.assertTrue(stopped.is_set())
        verify.assert_not_awaited()


class RecordedHistoryContractTests(unittest.TestCase):
    def setUp(self):
        self.auth = fixture_auth(*TARGET[:2])
        self.headers = {"Authorization": f"Bearer {fixture_token()}"}

    def boundary(self, profile):
        return patch.multiple(app.state, consumer_auth=self.auth, wp02_evaluation_trial=profile, create=True)

    def test_denial_precedes_source_and_runtime_release_is_closed(self):
        fetch = AsyncMock(wraps=collector().__call__)
        profile = trial(fetch, AsyncMock())
        with self.boundary(profile), TestClient(app) as client:
            for body, headers, expected in (
                ({**BODY, "cluster": "okai-wp06-b"}, self.headers, 403),
                ({**BODY, "workload": "other"}, self.headers, 403),
                (BODY, {}, 401),
            ):
                self.assertEqual(client.post(URL, json=body, headers=headers).status_code, expected)
            profile.live_release = Mock()
            self.assertEqual(client.post(URL, json=BODY, headers=self.headers).status_code, 403)
            profile.live_release.check.assert_not_called()
        fetch.assert_not_awaited()
        profile.propose.assert_not_awaited()

    def test_normal_trial_miswire_rejects_recorded_observations_and_gaps(self):
        collect = AsyncMock(wraps=collector().__call__)
        propose, verify, release = AsyncMock(), AsyncMock(), Mock()
        profile = HolmesWorkloadTrial(
            target_grants=[GRANT], release_grants=[GRANT], collect=collect, verify=verify,
            propose=propose, live_release=release,
        )
        with self.boundary(profile), TestClient(app) as client:
            response = client.post(URL, json=BODY, headers=self.headers)
            self.assertEqual(response.status_code, 503)
            self.assertEqual(response.json()["code"], "provider_unavailable")
            collect.assert_awaited_once()
            profile.collect = collector(digest="0" * 64)
            response = client.post(URL, json=BODY, headers=self.headers)
            self.assertEqual(response.status_code, 503)
            self.assertNotIn("evidence", response.json())
        propose.assert_not_awaited()
        verify.assert_not_awaited()
        self.assertFalse(any(call.kwargs.get("spend") for call in release.check.call_args_list))

    @unittest.skipUnless(os.getenv("WP02_CORE"), "Requires the pinned Reasoning Core")
    def test_http_publish_recorded_support_counter_and_withdrawal(self):
        check = pinned_verifier()
        fetch = AsyncMock(wraps=collector().__call__)
        profile = trial(fetch, check)
        with self.boundary(profile), TestClient(app) as client:
            reply = client.post(URL, json=BODY, headers=self.headers)
            self.assertEqual(reply.status_code, 200, reply.text)
            result = reply.json()
            self.assertEqual(result["summary"], ABSTENTION)
            self.assertFalse(result["probable_causes"])
            self.assertIn("Evidence of the earlier image-pull fault: wp14-history-fault, wp14-history-event.",
                          result["symptoms"])
            self.assertIn("Counter-evidence that the fault persisted: wp14-history-recovery.", result["symptoms"])
            self.assertEqual({e["source"] for e in result["evidence"]}, {RECORDED_HISTORY_SOURCE})
            self.assertEqual(result["effective_time_range"],
                             {"start": "2026-12-24T11:58:25Z", "end": "2026-12-24T11:59:30Z"})
            self.assertNotIn("synthetic-cluster-uid", reply.text)
            self.assertNotIn("synthetic-pull-event", reply.text)
            profile.collect = collector(digest="0" * 64)
            reply = client.post(URL, json=BODY, headers=self.headers)
            self.assertEqual(reply.status_code, 200, reply.text)
            self.assertEqual(reply.json()["summary"], ABSTENTION)
            self.assertEqual([ref["status"] for ref in reply.json()["evidence"]], ["unavailable"])
            profile.collect = fetch

            async def withdraw(target, capture, decision):
                outcome = await check(target, capture, decision)
                if decision == "recorded_history":
                    self.auth.grants[SUBJECT] = frozenset()
                return outcome

            profile.verify = withdraw
            denied = client.post(URL, json=BODY, headers=self.headers)
            self.assertEqual(denied.status_code, 403)
            self.assertNotIn("evidence", denied.json())
        profile.propose.assert_not_awaited()
