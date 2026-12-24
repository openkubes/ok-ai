from datetime import datetime, timedelta, timezone
import ssl
import unittest
import os
from dataclasses import replace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import patch

import httpx

from app import EvidenceStatus
from holmes_trial import LIVE_REF_SOURCE, release_packet, verifier
from producer_signals import PATH, PROFILE, ProducerSignals, ProducerSource, RegisteredResource
from wp04b_live import facts_digest


TARGET = ("lab-a", "synthetic", "same-name")


class ProducerSignalsTest(IsolatedAsyncioTestCase):
    def setUp(self):
        self.now = datetime.now(timezone.utc)
        self.source = ProducerSource("https://producer.example.test", ssl.create_default_context(), "cluster-uid-a")
        self.deployment = {
            "namespace": TARGET[1], "name": TARGET[2], "uid": "object-a",
            "desiredReplicas": 1, "readyReplicas": 0,
            "pods": [{"containers": [{"state": "waiting", "reason": "ImagePullBackOff", "restartCount": 0}],
                      "events": []}],
        }
        self.inventory = {
            "clusterId": "cluster-lab-a", "schema": "openkubes.workload-inventory/v1",
            "status": "observed", "observedAt": self.now.isoformat(), "deployments": [self.deployment],
        }
        self.identity = {"kubeSystemUid": self.source.cluster_uid}

    async def capture(self, kind="Deployment"):
        result = await self.capture_full(kind)
        return {observation.signal: observation.facts for observation in result.observations}

    async def capture_full(self, kind="Deployment"):
        service = ProducerSignals({TARGET[0]: self.source}, {TARGET: RegisteredResource(kind, "object-a")})
        def respond(request):
            self.assertEqual((request.method, request.url.path), ("GET", PATH))
            self.assertEqual(request.headers["X-OpenKubes-Cluster-Identity"], "v1")
            return httpx.Response(200, headers={"Content-Type": PROFILE},
                                  json={"data": {"clusterIdentity": self.identity, "workloadInventory": self.inventory}})
        real_client = httpx.AsyncClient
        with patch("producer_signals.httpx.AsyncClient",
                   side_effect=lambda **opts: real_client(transport=httpx.MockTransport(respond), **opts)):
            return await service(TARGET, "PT1H", timedelta(hours=1))

    async def test_pins_both_cluster_identifiers_and_workload_uid(self):
        self.assertEqual((await self.capture())["coverage"], {"window_covered": True})
        for item, field, wrong in (
            (self.identity, "kubeSystemUid", "cluster-uid-b"),
            (self.inventory, "clusterId", "cluster-lab-b"),
            (self.deployment, "uid", "object-b"),
        ):
            old, item[field] = item[field], wrong
            try:
                with self.subTest(field=field), self.assertRaises(ValueError):
                    await self.capture()
            finally:
                item[field] = old

    async def test_stale_snapshot_and_unobserved_service_are_coverage_only(self):
        self.inventory["observedAt"] = (self.now - timedelta(seconds=16)).isoformat()
        self.assertEqual(await self.capture(), {"coverage": {"window_covered": False}})
        self.inventory["observedAt"] = self.now.isoformat()
        self.inventory["services"] = [{
            "namespace": TARGET[1], "name": TARGET[2], "uid": "object-a", "status": "unobserved",
            "observedAt": self.now.isoformat(), "readyEndpoints": 0,
        }]
        self.assertEqual(await self.capture("Service"), {"coverage": {"window_covered": False}})
        self.inventory["services"][0]["status"] = "observed"
        self.assertEqual((await self.capture("Service"))["service-endpoints"], {"endpoints": 0})

    async def test_registry_refusal_event_must_be_inside_window(self):
        event = {"registryConnectionRefused": True, "observedAt": (self.now - timedelta(hours=2)).isoformat()}
        self.deployment["pods"][0]["events"] = [event]
        self.assertNotIn("event-observation", await self.capture())
        event["observedAt"] = (self.now - timedelta(seconds=2)).isoformat()
        self.assertEqual((await self.capture())["event-observation"], {"registry_connection_refused": True})

    def typed_event(self):
        self.source = replace(self.source, typed_events=True)
        self.deployment["replicaSets"] = [{"name": "same-name-rs", "uid": "rs-a"}]
        pod = self.deployment["pods"][0]
        pod.update(uid="pod-a", replicaSet="same-name-rs", replicaSetUid="rs-a")
        event = {"uid": "event-a", "involvedObjectUid": "pod-a", "type": "Warning",
                 "reason": "Failed", "registryConnectionRefused": True,
                 "observedAt": self.now.isoformat()}
        pod["events"] = [event]
        return event

    async def test_event_proof_is_bound_but_not_released(self):
        self.typed_event()
        capture = await self.capture_full()
        event = capture.observations[-1]
        self.assertEqual(event.event_provenance["cluster_uid"], "cluster-uid-a")
        self.assertEqual(event.event_provenance["deployment_uid"], "object-a")
        self.assertEqual(event.event_provenance["involved_object_uid"], "pod-a")
        self.assertEqual(event.event_provenance["event_uid"], "event-a")
        self.assertEqual(event.event_provenance["event_time"], self.now.isoformat())
        self.assertEqual(event.event_provenance["snapshot_time"], self.now.isoformat())
        self.assertEqual(event.collected_at, capture.window.end)
        self.assertGreaterEqual(event.collected_at, self.now)
        self.assertEqual(event.digest, facts_digest(event.verification_data))
        self.assertEqual(event.ref().status, EvidenceStatus.available)
        self.assertEqual(capture.incomplete_evidence, ())
        self.assertEqual(release_packet(TARGET, capture)["observations"][-1]["values"],
                         {"registry_connection_refused": True})

    async def test_empty_incomplete_stale_and_wrong_subject_have_distinct_status(self):
        event = self.typed_event()
        pod = self.deployment["pods"][0]
        for events, status in (
            ([], EvidenceStatus.partial),
            (None, EvidenceStatus.unavailable),
            ([{**event, "observedAt": (self.now - timedelta(seconds=16)).isoformat()}], EvidenceStatus.unavailable),
            ([{**event, "involvedObjectUid": "pod-b"}], EvidenceStatus.unavailable),
            ([{**event, "observedAt": (self.now + timedelta(hours=1)).isoformat()}], EvidenceStatus.unavailable),
            ([event, event], EvidenceStatus.unavailable),
            ([event, {**event, "uid": "event-b", "involvedObjectUid": "foreign"}], EvidenceStatus.unavailable),
            ([{**event, "uid": "wrong uid"}], EvidenceStatus.unavailable),
            ([{**event, "type": "Normal"}], EvidenceStatus.unavailable),
            ([{**event, "reason": ["invalid"]}], EvidenceStatus.unavailable),
            ([event] * 21, EvidenceStatus.unavailable),
            ([{k: v for k, v in event.items() if k != "involvedObjectUid"}], EvidenceStatus.unavailable),
        ):
            with self.subTest(events=events):
                pod["events"] = events
                capture = await self.capture_full()
                gap, = capture.incomplete_evidence
                self.assertEqual(gap.status, status)
                self.assertTrue(gap.reason)
                self.assertEqual(gap.uri is not None, status == EvidenceStatus.partial)
                self.assertNotIn("event-observation", [item.signal for item in capture.observations])
        pod["events"] = [event]
        pod["replicaSetUid"] = "foreign-rs"
        gap, = (await self.capture_full()).incomplete_evidence
        self.assertEqual(gap.status, EvidenceStatus.unavailable)
        pod["replicaSetUid"] = "rs-a"
        self.deployment["replicaSets"] = [None]
        gap, = (await self.capture_full()).incomplete_evidence
        self.assertEqual(gap.status, EvidenceStatus.unavailable)
        self.deployment["replicaSets"] = [{"name": "same-name-rs", "uid": "rs-a"}]
        pod["containers"] *= 2
        gap, = (await self.capture_full()).incomplete_evidence
        self.assertEqual(gap.status, EvidenceStatus.partial)
        pod["containers"].pop()
        self.inventory["observedAt"] = (self.now - timedelta(seconds=30)).isoformat()
        gap, = (await self.capture_full()).incomplete_evidence
        self.assertEqual(gap.status, EvidenceStatus.unavailable)

    @unittest.skipUnless(os.getenv("WP02_CORE"), "Requires the pinned Reasoning Core")
    async def test_real_verifier_support_abstention_and_replay(self):
        event = self.typed_event()
        run = verifier(os.getenv("WP02_NODE", "node"), os.environ["WP02_CORE"], source=LIVE_REF_SOURCE,
                       event_identity=lambda _: ("cluster-uid-a", "object-a"))
        capture = await self.capture_full()
        finding, support, counter = await run(TARGET, capture, "image_pull")
        self.assertEqual(finding, "image_pull")
        self.assertIn("wp04b-event-observation", support)
        self.assertEqual(counter, [])
        self.deployment["readyReplicas"] = 1
        capture = await self.capture_full()
        finding, support, counter = await run(TARGET, capture, "image_pull")
        self.assertEqual((finding, counter), ("abstain", ["wp04b-deployment-status"]))
        self.assertIn("wp04b-event-observation", support)
        replay = verifier(os.getenv("WP02_NODE", "node"), os.environ["WP02_CORE"], source=LIVE_REF_SOURCE,
                          event_identity=lambda _: ("cluster-uid-b", "object-b"))
        with self.assertRaises(ValueError):
            await replay(TARGET, capture, "image_pull")
        self.deployment["pods"][0]["events"] = [dict(event, involvedObjectUid="pod-replaced")]
        self.assertIsNone(await run(TARGET, await self.capture_full(), "image_pull"))
