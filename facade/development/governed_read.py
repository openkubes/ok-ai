"""One local pause and one operator-confirmed lookup. No resume or model-written answer."""
import asyncio
from dataclasses import dataclass
import json
import re
from time import monotonic
from uuid import uuid4

import httpx

from development.conversation import Answer, Binding, BoundResult, Owner, project
from development.model_conversation import MODEL, unique
from holmes_trial import HolmesChat

TOOL = "read_investigation_evidence"
QUESTION = "Which observation supports the earlier image-pull fault, and what weighs against it persisting?"


def payload(turn, question=QUESTION):
    definition = {"name": TOOL, "mode": "pause",
                  "description": "Request one authorized evidence read of the selected result. No parameters.",
                  "parameters": {"type": "object", "properties": {}, "additionalProperties": False}}
    controls = {key: False for key in ("intro", "ask_user", "time_skills", "toolset_instructions", "permission_errors",
                "general_instructions", "style_guide", "cluster_name", "todowrite_instructions", "todowrite_reminder")}
    return {"model": MODEL, "ask": f"{question} [turn {turn}]", "stream": True,
            "frontend_tools": [definition], "behavior_controls": controls,
            "additional_system_prompt": "Propose exactly one read_investigation_evidence call with {} to answer "
                                        "a question about the selected recorded investigation. Do not invent evidence."}


def require(condition):
    if not condition:
        raise ValueError("Invalid pause")


def pause_id(raw: bytes, ask: str) -> str:
    """Match the pinned Holmes stream in full, including its redundant call representations."""
    def invalid(_):
        raise ValueError("Invalid JSON number")

    frames = raw.decode("utf-8").split("\n\n")
    require(len(frames) == 5 and not frames[-1])
    events = []
    for frame, name in zip(frames[:-1], ("token_count", "start_tool_calling", "token_count", "approval_required")):
        event, data = frame.split("\n")
        require(event == "event: " + name and data.startswith("data: "))
        body = json.loads(data[6:], object_pairs_hook=unique, parse_constant=invalid)
        require(isinstance(body, dict))
        events.append(body)
    before, start, after, pause = events
    for counts in (before, after):
        require(set(counts) == {"metadata"} and isinstance(counts["metadata"], dict)
                and set(counts["metadata"]) == {"usage", "tokens", "max_tokens", "max_output_tokens", "costs"})
    call = start.get("id")
    require(isinstance(call, str) and re.fullmatch(r"call_[a-zA-Z0-9_-]{1,80}", call)
            and start == {"id": call, "tool_name": TOOL})
    history = pause.pop("conversation_history", None)
    require(pause.get("requires_approval") is True and pause == {
        "requires_approval": True, "analysis": None, "pending_approvals": [],
        "pending_frontend_tool_calls": [{"tool_call_id": call, "tool_name": TOOL, "arguments": {}}]})
    require(isinstance(history, list) and len(history) == 3 and all(isinstance(m, dict) for m in history))
    system, user, assistant = history
    for message, role in ((system, "system"), (user, "user"), (assistant, "assistant")):
        require(message.pop("role", None) == role and type(message.pop("token_count", None)) is int)
    require(set(system) == {"content"} and isinstance(system["content"], str) and user == {"content": ask})
    calls = assistant.pop("tool_calls", None)
    require(assistant == {"content": "", "provider_specific_fields": {"refusal": None}})
    require(calls == [{"id": call, "index": 0, "type": "function", "pending_frontend": True,
                       "function": {"name": TOOL, "arguments": "{}"}}]
            and type(calls[0]["index"]) is int and calls[0]["pending_frontend"] is True)
    return call


async def request_pause(chat: HolmesChat, turn: str, question=QUESTION):
    if (not chat.available or chat.model != MODEL or not chat.origin.startswith("http://127.0.0.1:")
            or chat.transport_factory is None or chat.tls_context is not None):
        raise ValueError("Expected isolated local Holmes")
    request = payload(turn, question)
    try:
        async with httpx.AsyncClient(transport=chat.transport_factory(), trust_env=False,
                                     follow_redirects=False, timeout=None) as client:
            async with client.stream("POST", chat.origin + "/api/chat", json=request,
                                     headers={"Authorization": "Bearer " + chat.bearer}) as response:
                require(response.status_code == 200 and
                        response.headers.get("content-type") == "text/event-stream; charset=utf-8"
                        and "content-encoding" not in response.headers)
                data = bytearray()
                async for chunk in response.aiter_bytes():
                    require(len(data) + len(chunk) <= 65536)
                    data.extend(chunk)
        return pause_id(data, request["ask"])
    except asyncio.CancelledError:
        await chat._stop()
        raise
    except (ValueError, RecursionError, httpx.HTTPError):
        raise ValueError("No valid evidence proposal") from None


@dataclass(frozen=True)
class Confirmation:
    turn: str
    call: str
    nonce: str
    target: tuple[str, str, str]
    result: str
    action: str = TOOL


class GovernedRead(BoundResult):
    """One server-held handle per fixture turn on a single event loop.

    The host supplies the exact ordered citation index from the selected
    invocation. Policy validates it and the entire binding on every check.
    Only lookup may retrieve the corresponding result and private Core proof.
    """
    def __init__(self, binding: Binding, refs: tuple[str, ...], authorize, lookup, *,
                 session_until: float, result_until: float, clock=monotonic, fixture_window=False):
        if (type(refs) is not tuple or len(refs) != 3 or not all(type(r) is str and r.strip() for r in refs)
                or len(set(refs)) != 3):
            raise PermissionError("Invalid selection")

        def current(selected, ids):
            return (not ids or ids == refs) and authorize(selected, TOOL, refs)

        self._fixture_window = fixture_window is True
        self.approve_until = None
        self._lookup = lookup
        self._decision = None
        super().__init__(binding, current, session_until=session_until, result_until=result_until, clock=clock)

    async def _run(self, owner, operation, seconds):
        deadline = min(self._until, self._clock() + seconds)

        async def dispatch():
            self._check(owner)
            if self._clock() >= deadline:
                raise TimeoutError
            return await operation()

        self._pending = asyncio.create_task(dispatch())
        try:
            async with asyncio.timeout(deadline - self._clock()) as timeout:
                value = await self._pending
            if asyncio.current_task().cancelling() or self._pending.cancelling():
                raise asyncio.CancelledError
            self._check(owner)
            if timeout.expired() or self._clock() >= deadline:
                raise TimeoutError
            return value
        finally:
            self._pending = None

    async def propose(self, owner: Owner, chat: HolmesChat, *, question=QUESTION) -> Confirmation:
        self._check(owner)
        if self._turns:
            raise PermissionError("Already proposed")
        self._turns = 1
        turn = str(uuid4())
        try:
            call = await self._run(owner, lambda: request_pause(chat, turn, question), 60)
            self.approve_until = min(self._until, self._clock() + (120 if self._fixture_window else 30))
            if not self._fixture_window:
                self._until = self.approve_until
            self._decision = Confirmation(turn, call, str(uuid4()), self._binding.target, self._binding.investigation_id)
            return self._decision
        except (asyncio.CancelledError, Exception):
            self.close()
            raise

    async def decide(self, owner: Owner, decision: Confirmation, *, approve: bool) -> Answer:
        self._check(owner)
        if self._decision is None:
            raise PermissionError("No pending read")
        # No await between consuming the decision and checking the explicit action.
        pending, self._decision = self._decision, None
        try:
            if self._clock() >= self.approve_until or type(decision) is not Confirmation or decision != pending or approve is not True:
                raise PermissionError("Read denied")
            async def approved_lookup():
                if self._clock() >= self.approve_until:
                    raise PermissionError("Expired approval")
                return await self._lookup(self._binding)
            result, proof = await self._run(owner, approved_lookup, 4)
            self._history = project(self._binding, result, proof)
            self._check(owner)
            answer = Answer(pending.turn, "abstained", "Insufficient verified historical evidence.")
            if self._history:
                answer = Answer(pending.turn, "observed",
                                "The earlier snapshot recorded an image-pull fault and a registry refusal Event. "
                                "The later ready snapshot weighs against persistence. Cause and current health "
                                "remain unknown.", self._history)
            self._answer = answer
            return answer
        except (asyncio.CancelledError, Exception):
            self.close()
            raise
