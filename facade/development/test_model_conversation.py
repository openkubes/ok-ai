"""Model-independent negative controls. Live local inference is a separate opt-in run."""
import asyncio
from dataclasses import replace
import json
import unittest
from unittest.mock import AsyncMock

import httpx

from development.model_conversation import LocalModelConversation, MODEL
from holmes_trial import HolmesChat
from test_conversation import original, Binding, Owner, ENROLLMENT, TARGET


class ModelTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        cls.result, cls.proof, cls.collect, cls.hosted = asyncio.run(original())
        cls.owner = Owner("private-identity", "private-provider", "private-subject", "private-session",
                          "private-epoch", "private-environment", ("private-tenant",))
        cls.bound = Binding(cls.owner, "private-result", cls.result.invocation_id, TARGET, **ENROLLMENT)
        early, event, later = cls.proof.capture.observations
        cls.plan = dict(scope="recorded", lead="interval", supporting=[early.id, event.id], counter=[later.id])

    def setUp(self):
        self.target = self.session = self.citations = True
        self.now = 1
        self.requests = []
        self.reply = {"analysis": json.dumps(self.plan), "tool_calls": [],
                      "conversation_history": ["untrusted transcript"]}
        self.stop = AsyncMock(return_value=True)
        self.chat = HolmesChat(origin="http://127.0.0.1:5050", model=MODEL, bearer="local-only",
                               stop_runtime=self.stop, transport_factory=lambda: httpx.MockTransport(self.send))
        self.turn = self.open()

    def open(self, **kw):
        def policy(binding, ids):
            return self.session and binding == self.bound and self.target and (not ids or self.citations)
        args = dict(binding=self.bound, result=self.result, proof=self.proof, authorize=policy,
                    session_until=200, result_until=100, clock=lambda: self.now, chat=self.chat)
        return LocalModelConversation(**(args | kw))

    def tearDown(self):
        self.collect.assert_awaited_once()
        self.hosted.assert_not_awaited()

    async def send(self, request):
        self.assertEqual(request.url.path, "/api/chat")
        self.requests.append(json.loads(request.content))
        return httpx.Response(200, json=self.reply)

    async def ask(self, question="How far apart are these observations?"):
        return await self.turn.follow_up(self.owner, question)

    async def test_server_context_and_independent_rendering(self):
        answer = await self.ask()
        self.assertIn("60 seconds", answer.text)
        self.assertEqual(answer.diagnosis, "abstained")
        self.assertEqual(answer.current_freshness, "unknown")
        self.reply["analysis"] = json.dumps(dict(self.plan, lead="recovery"))
        next_answer = await self.ask("How about the second one?")
        self.assertEqual(next_answer.history, answer.history)
        self.assertNotEqual(next_answer.turn_id, answer.turn_id)
        self.assertNotEqual(next_answer.text, answer.text)
        self.assertEqual(self.requests[1]["conversation_history"][-1]["content"], answer.text)
        self.assertNotIn("untrusted transcript", json.dumps(self.requests))
        self.assertNotIn("private-", json.dumps(self.requests))
        self.assertNotIn(self.bound.invocation_id, json.dumps(self.requests))
        self.assertNotIn(self.bound.deployment_uid, json.dumps(self.requests))
        self.assertFalse(any({"tools", "frontend_tools", "user_id", "conversation_id"} & req.keys()
                             or req["stream"] for req in self.requests))
        with self.assertRaises(PermissionError):
            await self.ask()
        self.assertEqual(len(self.requests), 2)

    async def test_incomplete_or_fabricated_claims_and_citations(self):
        first, second = self.plan["supporting"]
        for change in (dict(lead="currently_healthy"), dict(scope="outside"), dict(extra="arbitrary text"),
                       dict(supporting=[first, first]), dict(supporting=[second, "unrelated"]), dict(counter=[]),
                       dict(counter=[first]), dict(counter=self.plan["counter"] * 2), dict(counter=[{}]),
                       dict(supporting=[]), dict(lead="abstain")):
            self.reply["analysis"] = json.dumps(self.plan | change)
            self.turn = self.open()
            answer = await self.ask()
            self.assertEqual(answer.outcome, "abstained")
            self.assertIsNone(answer.history)
            with self.assertRaises(PermissionError):
                self.turn.citation(self.owner, self.bound.invocation_id, first)

    async def test_ambiguous_malformed_or_tool_responses(self):
        valid = self.reply
        for changes in (dict(tool_calls=[{"name": "anything"}]), dict(pending_approvals=["anything"]),
                        dict(analysis="not JSON"), dict(analysis="x"*1025), dict(analysis=None),
                        dict(analysis='{"lead":"fault",' + valid["analysis"][1:])):
            self.reply = valid | changes
            self.turn = self.open()
            self.assertIsNone((await self.ask()).history)

    async def test_foreign_context_denied_before_model_and_on_reads(self):
        for other in (replace(self.owner, session="replacement"), replace(self.owner, tenants=("other",))):
            with self.assertRaises(PermissionError):
                await self.turn.follow_up(other, "How are things now?")
        self.assertFalse(self.requests)
        answer = await self.ask()
        citation = answer.history.counter[0]
        with self.assertRaises(PermissionError):
            self.turn.citation(self.owner, "other", citation.id)
        self.assertEqual(self.turn.citation(self.owner, citation.invocation_id, citation.id), citation)
        self.target = False
        with self.assertRaises(PermissionError):
            self.turn.citation(self.owner, citation.invocation_id, citation.id)
        self.target = True
        with self.assertRaises(PermissionError):
            self.turn.read(self.owner)
        with self.assertRaises(PermissionError):
            await self.ask()
        self.assertEqual(len(self.requests), 1)

    async def test_lost_authority_before_inference_or_publication(self):
        for attr in ("session", "target", "citations", "now"):
            self.turn = self.open()
            original = getattr(self, attr)
            async def withdraw(request):
                setattr(self, attr, 101 if attr == "now" else False)
                return httpx.Response(200, json=self.reply)
            self.chat.transport_factory = lambda: httpx.MockTransport(withdraw)
            with self.assertRaises(PermissionError):
                await self.ask()
            setattr(self, attr, original)
            with self.assertRaises(PermissionError):
                self.turn.read(self.owner)
        self.turn = self.open()
        self.target = False
        self.chat.transport_factory = lambda: self.fail("authorization must precede inference")
        with self.assertRaises(PermissionError):
            await self.ask()

    async def test_second_turn_cancellation_stops_transport_and_retires_handle(self):
        await self.ask()
        started = asyncio.Event()
        async def hold(_):
            started.set()
            await asyncio.Event().wait()
        self.chat.transport_factory = lambda: httpx.MockTransport(hold)
        task = asyncio.create_task(self.ask("And the later one?"))
        await asyncio.wait_for(started.wait(), 1)
        self.turn.close()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(task, 1)
        self.stop.assert_awaited_once()
        self.assertFalse(self.chat.available)
        with self.assertRaises(PermissionError):
            self.turn.read(self.owner)

    async def test_missing_proof_skips_inference(self):
        self.turn = self.open(proof=replace(self.proof, verdict=None))
        self.assertIsNone((await self.ask()).history)
        self.assertFalse(self.requests)

    async def test_no_model_can_override_explicit_scope_veto(self):
        for question in ("Is it healthy now?", "What caused it?", "Roll this back", "Check another workload"):
            self.turn = self.open()
            answer = await self.ask(question)
            self.assertIsNone(answer.history)
            self.assertEqual(answer.outcome, "abstained")
        self.assertFalse(self.requests)
