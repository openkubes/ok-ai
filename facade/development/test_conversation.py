"""Offline ADR-021 request followed by local reads. No live session or model."""

import asyncio
from dataclasses import asdict, replace
import json
import unittest
from unittest.mock import AsyncMock, patch

import httpx

from app import WorkloadInvestigation
from development.conversation import Binding, Conversation, CoreProof, Owner
from test_recorded_history import (
    BODY, ENROLLMENT, TARGET, URL, app, collector, fixture_auth, fixture_token, pinned_verifier, trial,
)


async def original():
    """Request-local proof stays private until the authenticated request succeeds."""
    check = pinned_verifier()
    collect = AsyncMock(wraps=collector().__call__)
    proofs = []

    class LocalTrial:
        async def investigate(self, request, body, duration):
            async def verify(target, capture, decision):
                verdict = await check(target, capture, decision)
                if decision == "recorded_history":
                    proofs.append(CoreProof(request.state.invocation_id, capture, verdict))
                return verdict

            self.profile = trial(collect, verify)
            return await self.profile.investigate(request, body, duration)

    local = LocalTrial()
    with patch.multiple(app.state, consumer_auth=fixture_auth(*TARGET[:2]), wp02_evaluation_trial=local, create=True):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://fixture.invalid") as client:
            response = await client.post(URL, json=BODY, headers={"Authorization": "Bearer " + fixture_token()})
    response.raise_for_status()
    proof, = proofs
    result = WorkloadInvestigation.model_validate(response.json())
    assert result.invocation_id == proof.invocation_id == response.headers["X-Invocation-Id"]
    return result, proof, collect, local.profile.propose


class FollowUpTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        cls.result, cls.proof, cls.collect, cls.propose = asyncio.run(original())
        cls.owner = Owner("test", "provider", "human", "session-a", "epoch", "dev", ("tenant",))
        cls.bound = Binding(cls.owner, "selected", cls.result.invocation_id, TARGET, **ENROLLMENT)
        cls.ids = tuple(item.id for item in cls.proof.capture.observations)

    def setUp(self):
        self.now = 0
        self.current = self.bound
        self.target_allowed = True
        self.allowed = set(self.ids)
        self.turn = self.open()

    def authorize(self, binding, ids):
        return self.target_allowed and binding == self.current and self.allowed.issuperset(ids)

    def open(self, **overrides):
        args = dict(binding=self.bound, result=self.result, proof=self.proof, authorize=self.authorize,
                    clock=lambda: self.now, session_until=600, result_until=400)
        return Conversation(**(args | overrides))

    def tearDown(self):
        self.collect.assert_awaited_once()
        self.propose.assert_not_awaited()

    async def test_one_invocation_preserves_observations_and_abstention(self):
        with patch.object(httpx.AsyncClient, "send", side_effect=AssertionError("unexpected request")), \
                patch("socket.socket.connect", side_effect=AssertionError("unexpected network")):
            answer = await self.turn.follow_up(self.owner, "What evidence suggests it recovered?")
            self.assertEqual(answer.outcome, "observed")
            self.assertEqual(answer.diagnosis, "abstained")
            self.assertEqual((answer.current_freshness, answer.continuous_coverage), ("unknown", "unavailable"))
            self.assertEqual(answer, self.turn.read(self.owner))
            history = answer.history
            self.assertEqual(history.supporting_claim, "earlier_image_pull_fault")
            self.assertEqual(history.counter_to_claim, "fault_persisted_at_later_capture")
            self.assertEqual([x.id for x in history.supporting], list(self.ids[:2]))
            self.assertEqual([x.id for x in history.counter], list(self.ids[2:]))
            self.assertLess(history.supporting[0].observed_at, history.counter[0].observed_at)
            for ref in history.supporting + history.counter:
                self.assertEqual(ref, self.turn.citation(self.owner, self.bound.invocation_id, ref.id))
            with self.assertRaises(PermissionError):
                await self.turn.follow_up(self.owner, "Did it recover?")
            for invocation, key in (("other", self.ids[0]), (self.bound.invocation_id, "missing")):
                with self.assertRaises(PermissionError):
                    self.turn.citation(self.owner, invocation, key)
            print(json.dumps(asdict(answer), default=str))

    async def test_unproven_or_unrelated_questions_get_no_citations(self):
        for question in ("Is it healthy now?", "Restart it", "Why did it fail?", "Did it recover? Also change clusters"):
            turn = self.open()
            answer = await turn.follow_up(self.owner, question)
            self.assertEqual(answer.outcome, "abstained")
            self.assertIsNone(answer.history)
            with self.assertRaises(PermissionError):
                turn.citation(self.owner, self.bound.invocation_id, self.ids[0])
        for question in (" ", "x" * 257, {"target": "other"}):
            with self.assertRaises(ValueError):
                await self.turn.follow_up(self.owner, question)

    async def test_foreign_readers_cannot_access_or_consume_the_turn(self):
        for field in vars(self.owner):
            foreign = replace(self.owner, **{field: ("other",) if field == "tenants" else "other"})
            with self.assertRaises(PermissionError):
                await self.turn.follow_up(foreign, "Did it recover?")
        await self.turn.follow_up(self.owner, "Did it recover?")
        for field in vars(self.owner):
            foreign = replace(self.owner, **{field: ("other",) if field == "tenants" else "other"})
            self.denied(self.turn, foreign)
        self.assertIsNotNone(self.turn.read(self.owner).history)

    def denied(self, turn, owner):
        with self.assertRaises(PermissionError):
            turn.read(owner)
        with self.assertRaises(PermissionError):
            turn.citation(owner, self.bound.invocation_id, self.ids[0])

    async def test_recheck_on_each_read_and_no_resurrection(self):
        for change in (None, replace(self.bound, owner=replace(self.owner, session="replacement")),
                       replace(self.bound, target=("other", *TARGET[1:])), replace(self.bound, deployment_uid="new"),
                       replace(self.bound, investigation_id="other"), replace(self.bound, invocation_id="other")):
            for citation_first in (True, False):
                turn = self.open()
                await turn.follow_up(self.owner, "What evidence supports this result?")
                self.current = change
                with self.assertRaises(PermissionError):
                    if citation_first:
                        turn.citation(self.owner, self.bound.invocation_id, self.ids[0])
                    else:
                        turn.read(self.owner)
                self.current = self.bound
                self.denied(turn, self.owner)

    async def test_target_only_withdrawal_keeps_session_valid(self):
        for first in ("admission", "read", "citation"):
            turn = self.open()
            if first != "admission":
                await turn.follow_up(self.owner, "Did it recover?")
            self.target_allowed = False
            self.assertEqual(self.current, self.bound)
            with self.assertRaises(PermissionError):
                if first == "admission":
                    await turn.follow_up(self.owner, "Did it recover?")
                elif first == "read":
                    turn.read(self.owner)
                else:
                    turn.citation(self.owner, self.bound.invocation_id, self.ids[-1])
            self.target_allowed = True
            self.denied(turn, self.owner)

    async def test_citation_only_withdrawal_hides_entire_answer(self):
        await self.turn.follow_up(self.owner, "Did it recover?")
        self.allowed.remove(self.ids[-1])
        self.denied(self.turn, self.owner)

    async def test_admission_denial_and_unavailable_authority(self):
        self.current = None
        with patch("development.conversation.recorded_intent") as propose:
            with self.assertRaises(PermissionError):
                await self.turn.follow_up(self.owner, "Did it recover?")
            propose.assert_not_called()
        for policy in (lambda *_: None, lambda *_: 1, lambda *_: 1 / 0):
            with self.assertRaises(PermissionError):
                self.open(authorize=policy)

    async def test_expiry_uses_earliest_deadline(self):
        for session, result, end in ((1, 2, 1), (2, 1, 1), (500, 600, 300)):
            self.now = 0
            turn = self.open(session_until=session, result_until=result)
            await turn.follow_up(self.owner, "Did it recover?")
            self.now = end
            self.denied(turn, self.owner)
            self.now = 0
            self.denied(turn, self.owner)

    async def test_mixed_invocation_uid_or_cluster_rejected(self):
        for field in ("namespace_uid", "cluster_uid", "deployment_uid", "invocation_id"):
            self.current = replace(self.bound, **{field: "replacement"})
            with self.assertRaises(PermissionError):
                self.open(binding=self.current)
        self.current = self.bound
        with self.assertRaises(PermissionError):
            self.open(proof=replace(self.proof, invocation_id="other"))
        with self.assertRaises(PermissionError):
            self.open(result=self.result.model_copy(update={"cluster": "other"}))

    async def test_ambiguous_missing_unverified_and_contradictory_refs_abstain(self):
        first, second, third, gap = self.result.evidence
        for refs in ([first, first, third, gap], [first, second, third, gap, first], [first, second, gap],
                     [first.model_copy(update={"status": "unavailable"}), second, third, gap]):
            turn = self.open(result=self.result.model_copy(update={"evidence": refs}))
            self.assertIsNone((await turn.follow_up(self.owner, "Did it recover?")).history)
        for verdict in (None, ["abstain", [first.id, second.id], [first.id]], ["healthy", [], []]):
            turn = self.open(proof=replace(self.proof, verdict=verdict))
            self.assertIsNone((await turn.follow_up(self.owner, "Did it recover?")).history)

    async def test_inconsistent_observation_facts_cannot_support_answer(self):
        for index in range(3):
            items = list(self.proof.capture.observations)
            items[index] = replace(items[index], facts={})
            capture = replace(self.proof.capture, observations=tuple(items))
            turn = self.open(proof=replace(self.proof, capture=capture))
            answer = await turn.follow_up(self.owner, "Did it recover?")
            self.assertEqual(answer.outcome, "abstained")
            self.assertIsNone(answer.history)
        first, event, later = self.proof.capture.observations
        foreign = replace(event, event_provenance={**event.event_provenance, "involved_object_uid": "other"})
        with self.assertRaises(PermissionError):
            self.open(proof=replace(self.proof, capture=replace(self.proof.capture, observations=(first, foreign, later))))

    async def test_loop_timeout_cannot_publish_a_suppressed_cancellation(self):
        async def late(_):
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                return "explain_history"

        with patch("development.conversation.TURN_SECONDS", 0.02), patch("development.conversation.recorded_intent", late):
            with self.assertRaisesRegex(TimeoutError, "Turn expired"):
                await asyncio.wait_for(self.turn.follow_up(self.owner, "Did it recover?"), 1)
        self.denied(self.turn, self.owner)

    async def test_cancel_concurrency_and_late_delivery(self):
        for mode in ("withdraw", "replace", "expire", "timeout", "cancel", "logout"):
            self.target_allowed = True
            self.current, self.now = self.bound, 0
            turn = self.open()
            started, done = asyncio.Event(), asyncio.Event()

            async def delayed(_):
                started.set()
                try:
                    await done.wait()
                except asyncio.CancelledError:
                    pass  # Simulate a late success after cancellation.
                return "explain_history"

            with patch("development.conversation.recorded_intent", delayed):
                pending = asyncio.create_task(turn.follow_up(self.owner, "Did it recover?"))
                await asyncio.wait_for(started.wait(), 1)
                with self.assertRaises(PermissionError):
                    await turn.follow_up(self.owner, "Did it recover?")
                if mode == "withdraw":
                    self.target_allowed = False
                elif mode == "replace":
                    self.current = replace(self.bound, owner=replace(self.owner, session="replacement"))
                elif mode == "timeout":
                    self.now = 4
                elif mode == "expire":
                    self.now = 300
                elif mode == "cancel":
                    pending.cancel()
                else:
                    turn.close()
                done.set()
                with self.assertRaises(TimeoutError if mode == "timeout" else (asyncio.CancelledError, PermissionError)):
                    await asyncio.wait_for(pending, 1)
                self.denied(turn, self.owner)
