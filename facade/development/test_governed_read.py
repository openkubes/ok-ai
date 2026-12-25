"""One genuine synthetic ADR-021 result. Simulate only Holmes, caller facts and policy."""
import asyncio
from dataclasses import replace
import json
import unittest
from unittest.mock import AsyncMock

import httpx

from development.conversation import Binding, Owner
from development.governed_read import GovernedRead, MODEL, QUESTION, TOOL
from holmes_trial import HolmesChat
from test_conversation import ENROLLMENT, TARGET, original


def stream(ask):
    call = "call_synthetic"
    history = [
        {"role": "system", "content": "fixture", "token_count": 1},
        {"role": "user", "content": ask, "token_count": 2},
        {"role": "assistant", "content": "", "token_count": 3, "provider_specific_fields": {"refusal": None},
         "tool_calls": [{"id": call, "type": "function", "pending_frontend": True, "index": 0,
                         "function": {"name": TOOL, "arguments": "{}"}}]},
    ]
    pause = {"analysis": None, "conversation_history": history, "pending_approvals": [], "requires_approval": True,
             "pending_frontend_tool_calls": [{"tool_call_id": call, "tool_name": TOOL, "arguments": {}}]}
    counts = {"metadata": dict.fromkeys(["usage", "tokens", "max_tokens", "max_output_tokens", "costs"], 1)}
    frames = [("token_count", counts), ("start_tool_calling", {"id": call, "tool_name": TOOL}),
              ("token_count", counts), ("approval_required", pause)]
    return "".join(f"event: {event}\ndata: {json.dumps(data)}\n\n" for event, data in frames)


class GovernedTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        cls.result, cls.proof, cls.collect, cls.hosted = asyncio.run(original())
        cls.owner = Owner("test", "provider", "subject", "session", "epoch", "dev", ("tenant",))
        cls.bound = Binding(cls.owner, "selected", cls.result.invocation_id, TARGET, **ENROLLMENT)
        cls.refs = tuple(item.id for item in cls.proof.capture.observations)

    def setUp(self):
        self.now = 0
        self.current = self.bound
        self.allowed = set(self.refs)
        self.tool = TOOL
        self.lookup = AsyncMock(return_value=(self.result, self.proof))
        self.stop = AsyncMock(return_value=True)
        self.transform = lambda raw: raw
        self.calls = []
        self.chat = HolmesChat(origin="http://127.0.0.1:5050", model=MODEL, bearer="local", stop_runtime=self.stop,
                               transport_factory=lambda: httpx.MockTransport(self.bridge))
        self.handle = self.open()

    def tearDown(self):
        self.collect.assert_awaited_once()
        self.hosted.assert_not_awaited()

    def open(self):
        def authorize(binding, tool, ids):
            return binding == self.current and tool == self.tool and ids == self.refs and self.allowed.issuperset(ids)
        return GovernedRead(self.bound, self.refs, authorize, self.lookup, clock=lambda: self.now,
                            result_until=80, session_until=90)

    async def bridge(self, request):
        body = json.loads(request.content)
        self.assertTrue(body["stream"])
        tool, = body["frontend_tools"]
        self.assertEqual((tool["name"], tool["mode"]), (TOOL, "pause"))
        self.assertEqual(tool["parameters"], {"type": "object", "properties": {}, "additionalProperties": False})
        self.assertTrue(body["ask"].startswith(QUESTION))
        for value in (*self.refs, self.bound.invocation_id, self.bound.deployment_uid, self.owner.session):
            self.assertNotIn(value, request.content.decode())
        raw = stream(body["ask"])
        self.calls.append(raw)
        return httpx.Response(200, text=self.transform(raw), headers={"Content-Type": "text/event-stream; charset=utf-8"})

    async def test_exactly_once_even_concurrently(self):
        decision = await self.handle.propose(self.owner, self.chat)
        self.assertEqual((decision.target, decision.result, decision.action), (TARGET, "selected", TOOL))
        self.lookup.assert_not_called()
        with self.assertRaises(PermissionError):
            self.handle.read(self.owner)
        with self.assertRaises(PermissionError):
            await self.handle.propose(self.owner, self.chat)
        outcomes = await asyncio.gather(*(self.handle.decide(self.owner, decision, approve=True)
                                          for _ in range(8)), return_exceptions=True)
        self.assertEqual(sum(isinstance(x, PermissionError) for x in outcomes), 7)
        answer = self.handle.read(self.owner)
        self.assertIn(answer, outcomes)
        self.assertEqual((answer.turn_id, answer.outcome, answer.diagnosis), (decision.turn, "observed", "abstained"))
        self.assertEqual((answer.current_freshness, answer.continuous_coverage), ("unknown", "unavailable"))
        refs = answer.history.supporting + answer.history.counter
        self.assertEqual(tuple(ref.id for ref in refs), self.refs)
        for ref in refs:
            self.assertEqual(self.handle.citation(self.owner, ref.invocation_id, ref.id), ref)
        for invocation, key in [("foreign", self.refs[0]), (self.bound.invocation_id, "missing")]:
            with self.assertRaises(PermissionError):
                self.handle.citation(self.owner, invocation, key)
        with self.assertRaises(PermissionError):
            await self.handle.decide(self.owner, decision, approve=True)
        self.assertEqual(len(self.calls), 1)
        self.lookup.assert_awaited_once_with(self.bound)

    async def test_malformed_streams_and_mixed_actions_never_dispatch(self):
        substitutions = [
            (TOOL, "other"), ('"arguments": {}', '"arguments": {"id": 1}'),
            ('"arguments": "{}"', '"arguments": "null"'), ('"index": 0', '"index": false'),
            ('"analysis": null', '"analysis": "claim"'), ('"pending_approvals": []', '"pending_approvals": [1]'),
            ('"requires_approval": true', '"requires_approval": 1'), ('"tool_calls": [', '"tool_calls": [{},'),
            ('"pending_frontend_tool_calls": [', '"pending_frontend_tool_calls": [{},'),
            ('"arguments": {}', '"extra": null, "arguments": {}'),
            ('"arguments": {}', '"arguments": {"x":1}, "arguments": {}'),
            ('"pending_frontend": true', '"pending_frontend": false'),
            ('"tool_call_id": "call_synthetic"', '"tool_call_id": "call_wrong"'),
            ("event: token_count", "event: answer"), ('"refusal": null', '"refusal": "no"'),
        ]
        for old, new in substitutions:
            with self.subTest(old=old, new=new), self.assertRaises(ValueError):
                self.transform = lambda raw: raw.replace(old, new)
                await self.open().propose(self.owner, self.chat)
        for self.transform in (lambda r: r + r, lambda r: r[:-1], lambda r: r + "x" * 65536,
                               lambda r: r.replace("call_synthetic", ""), lambda r: self.calls[0]):
            with self.assertRaises(ValueError):
                await self.open().propose(self.owner, self.chat)
        self.lookup.assert_not_called()

    async def test_explicit_decision_cannot_be_substituted_or_retried(self):
        previous = await self.handle.propose(self.owner, self.chat)
        for edit in ({}, {"nonce": "x"}, {"turn": "x"}, {"call": "call_x"}, {"result": "other"},
                     {"target": ("other", "ns", "deployment")}, {"action": "other"}, None, False, 1, "yes"):
            handle = self.open()
            decision = await handle.propose(self.owner, self.chat)
            with self.assertRaises(PermissionError):
                if isinstance(edit, dict):
                    await handle.decide(self.owner, replace(decision, **edit) if edit else previous, approve=True)
                else:
                    await handle.decide(self.owner, decision, approve=edit)
            with self.assertRaises(PermissionError):
                await handle.decide(self.owner, decision, approve=True)
        self.lookup.assert_not_called()

    async def test_foreign_sessions_and_identity_changes(self):
        decision = await self.handle.propose(self.owner, self.chat)
        for field in ("identity", "provider", "subject", "session", "epoch", "environment", "tenants", "method"):
            foreign = replace(self.owner, **{field: ("foreign",) if field == "tenants" else "other"})
            with self.assertRaises(PermissionError):
                await self.handle.decide(foreign, decision, approve=True)
        self.current = replace(self.bound, owner=replace(self.owner, session="replacement"))
        with self.assertRaises(PermissionError):
            await self.handle.decide(self.owner, decision, approve=True)
        self.lookup.assert_not_called()

    async def test_withdrawal_and_replaced_uids_before_dispatch(self):
        for field in ("cluster_uid", "namespace_uid", "deployment_uid", "investigation_id", "invocation_id"):
            self.current = self.bound
            handle = self.open()
            decision = await handle.propose(self.owner, self.chat)
            self.current = replace(self.bound, **{field: "replacement"})
            with self.assertRaises(PermissionError):
                await handle.decide(self.owner, decision, approve=True)
        self.current = self.bound
        decision = await self.handle.propose(self.owner, self.chat)
        self.tool = None
        with self.assertRaises(PermissionError):
            await self.handle.decide(self.owner, decision, approve=True)
        with self.assertRaises(PermissionError):
            self.open()
        self.lookup.assert_not_called()

    async def test_expired_decision_and_late_proposal(self):
        decision = await self.handle.propose(self.owner, self.chat)
        self.now = 30
        with self.assertRaises(PermissionError):
            await self.handle.decide(self.owner, decision, approve=True)
        def advance(raw):
            self.now = 80
            return raw
        self.transform = advance
        with self.assertRaises(PermissionError):
            await self.open().propose(self.owner, self.chat)
        self.lookup.assert_not_called()

    async def test_withdrawal_during_lookup_or_late_return_never_publishes(self):
        for cause in ("target", "citation", "late"):
            self.setUp()
            decision = await self.handle.propose(self.owner, self.chat)
            async def withdraw(_):
                if cause == "target":
                    self.current = None
                elif cause == "citation":
                    self.allowed.clear()
                else:
                    self.now = 4
                return self.result, self.proof
            self.lookup.side_effect = withdraw
            with self.assertRaises((PermissionError, TimeoutError)):
                await self.handle.decide(self.owner, decision, approve=True)
            self.current = self.bound
            self.allowed.update(self.refs)
            with self.assertRaises(PermissionError):
                self.handle.read(self.owner)
            self.lookup.assert_awaited_once()

    async def test_current_rights_on_stored_answer_and_citation(self):
        for cause in ("target", "citation", "expiry", "session"):
            self.setUp()
            decision = await self.handle.propose(self.owner, self.chat)
            await self.handle.decide(self.owner, decision, approve=True)
            if cause == "target":
                self.current = None
            elif cause == "citation":
                self.allowed.remove(self.refs[-1])
            elif cause == "expiry":
                self.now = 30
            else:
                self.current = replace(self.bound, owner=replace(self.owner, epoch="replacement"))
            with self.assertRaises(PermissionError):
                self.handle.citation(self.owner, self.bound.invocation_id, self.refs[0])
            with self.assertRaises(PermissionError):
                self.handle.read(self.owner)

    async def test_duplicate_and_conflicting_evidence_abstain_without_citations(self):
        duplicate = self.result.model_copy(update={"evidence": [self.result.evidence[0]] * 4})
        for result, proof in [(duplicate, self.proof), (self.result, replace(self.proof, verdict=None)),
                              (self.result, replace(self.proof, verdict=["abstain", self.refs[:2], ["wrong"]]))]:
            self.lookup.return_value = (result, proof)
            handle = self.open()
            answer = await handle.decide(self.owner, await handle.propose(self.owner, self.chat), approve=True)
            self.assertEqual((answer.outcome, answer.history), ("abstained", None))
            with self.assertRaises(PermissionError):
                handle.citation(self.owner, self.bound.invocation_id, self.refs[0])

    async def test_cancelled_lookup_rejects_late_success(self):
        started = asyncio.Event()
        async def late(_):
            started.set()
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                return self.result, self.proof
        self.lookup.side_effect = late
        decision = await self.handle.propose(self.owner, self.chat)
        pending = asyncio.create_task(self.handle.decide(self.owner, decision, approve=True))
        await asyncio.wait_for(started.wait(), 1)
        pending.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await pending
        with self.assertRaises(PermissionError):
            self.handle.read(self.owner)
        self.lookup.assert_awaited_once()

    async def test_close_cancels_proposal_and_stops_transport(self):
        started = asyncio.Event()
        async def wait(_):
            started.set()
            await asyncio.sleep(10)
        self.chat.transport_factory = lambda: httpx.MockTransport(wait)
        pending = asyncio.create_task(self.handle.propose(self.owner, self.chat))
        await asyncio.wait_for(started.wait(), 1)
        self.handle.close()
        with self.assertRaises(asyncio.CancelledError):
            await pending
        self.stop.assert_awaited_once()
        self.assertEqual(self.chat.state, "terminated")
        self.lookup.assert_not_called()

    async def test_policy_failure_between_confirmation_and_dispatch(self):
        decision = await self.handle.propose(self.owner, self.chat)
        asyncio.get_running_loop().call_soon(setattr, self, "current", None)
        with self.assertRaises(PermissionError):
            await self.handle.decide(self.owner, decision, approve=True)
        self.lookup.assert_not_called()

    async def test_foreign_proof_and_mismatched_citation_index_never_publish(self):
        for other in ("proof", "index"):
            self.setUp()
            if other == "proof":
                self.lookup.return_value = (self.result, replace(self.proof, invocation_id="other"))
            else:
                self.refs = (*self.refs[:2], "foreign")
                self.allowed = set(self.refs)
                self.handle = self.open()
            decision = await self.handle.propose(self.owner, self.chat)
            with self.assertRaises(PermissionError):
                await self.handle.decide(self.owner, decision, approve=True)
            with self.assertRaises(PermissionError):
                self.handle.read(self.owner)

    def window(self, session=3600, result=600):
        return GovernedRead(self.bound, self.refs, lambda b, t, ids: b == self.current and self.allowed.issuperset(ids), self.lookup, session_until=session, result_until=result, clock=lambda: self.now, fixture_window=True)

    async def test_exact_120_never_executes(self):
        h = self.window()
        d = await h.propose(self.owner, self.chat)
        self.assertEqual(h.approve_until, 120)
        self.now = 120
        with self.assertRaises(PermissionError):
            await h.decide(self.owner, d, approve=True)
        self.now = 1
        with self.assertRaises(PermissionError):
            await h.decide(self.owner, d, approve=True)
        self.lookup.assert_not_called()

    async def test_new_limits_never_reset(self):
        for sess, res, end in [(3600, 600, 300), (200, 600, 200), (3600, 175, 175)]:
            self.setUp()
            h = self.window(sess, res)
            d = await h.propose(self.owner, self.chat)
            self.now = 119.9
            a = await h.decide(self.owner, d, approve=True)
            with self.assertRaises(PermissionError):
                await h.decide(self.owner, d, approve=True)
            self.now = end - 0.01
            for _ in range(20):
                self.assertEqual(h.read(self.owner), a)
                h.citation(self.owner, self.bound.invocation_id, self.refs[0])
            self.now = end
            with self.assertRaises(PermissionError):
                h.read(self.owner)
            self.now = 121
            with self.assertRaises(PermissionError):
                h.citation(self.owner, self.bound.invocation_id, self.refs[0])
            self.lookup.assert_awaited_once()

    async def test_withdrawal_irreversible(self):
        h = self.window()
        d = await h.propose(self.owner, self.chat)
        await h.decide(self.owner, d, approve=True)
        self.now = 150
        self.allowed.remove(self.refs[-1])
        with self.assertRaises(PermissionError):
            h.read(self.owner)
        self.allowed.update(self.refs)
        with self.assertRaises(PermissionError):
            h.citation(self.owner, self.bound.invocation_id, self.refs[0])

    async def test_result_expires_first(self):
        h = self.window(result=18)
        d = await h.propose(self.owner, self.chat)
        self.assertEqual(h.approve_until, 18)
        self.now = 18
        with self.assertRaises(PermissionError):
            await h.decide(self.owner, d, approve=True)
        self.lookup.assert_not_called()
