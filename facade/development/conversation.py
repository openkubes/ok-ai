"""One local, read-only follow-up. No HTTP entry point, transcript or provider."""

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
import math
from time import monotonic
from typing import Literal
from uuid import uuid4

from app import WorkloadInvestigation
from holmes_trial import ABSTENTION, RECORDED_HISTORY_SOURCE, Capture
from recorded_history import TARGET

TURN_SECONDS = 4


@dataclass(frozen=True)
class Owner:
    """Trusted BFF facts. Independent of the technical ADR-021 caller."""
    identity: str
    provider: str
    subject: str
    session: str
    epoch: str
    environment: str
    tenants: tuple[str, ...]
    method: str = "OIDC"


@dataclass(frozen=True)
class Binding:
    owner: Owner
    investigation_id: str
    invocation_id: str
    target: tuple[str, str, str]  # cluster, namespace, Deployment
    cluster_uid: str
    namespace_uid: str
    deployment_uid: str


@dataclass(frozen=True)
class Citation:
    invocation_id: str
    id: str
    type: str
    source: str
    observed_at: datetime


@dataclass(frozen=True)
class History:
    supporting: tuple[Citation, ...]
    counter: tuple[Citation, ...]
    start: datetime
    end: datetime
    supporting_claim: str = "earlier_image_pull_fault"
    counter_to_claim: str = "fault_persisted_at_later_capture"


@dataclass(frozen=True)
class Answer:
    turn_id: str
    outcome: Literal["observed", "abstained"]
    text: str
    history: History | None = None
    current_freshness: str = "unknown"
    continuous_coverage: str = "unavailable"
    diagnosis: str = "abstained"


@dataclass(frozen=True)
class CoreProof:
    """Trusted request-local output of the pinned recorded-history verifier."""
    invocation_id: str
    capture: Capture
    verdict: list | None


def project(binding: Binding, result: WorkloadInvestigation, proof: CoreProof) -> History | None:
    """Join one request-local Core verdict to its final, admitted ADR-021 result."""
    capture, verdict = proof.capture, proof.verdict
    if (binding.target != TARGET or binding.target != (result.cluster, result.namespace, result.workload)
            or binding.invocation_id != result.invocation_id or proof.invocation_id != result.invocation_id):
        raise PermissionError("Result unavailable")
    refs = result.evidence
    observations = capture.observations
    if (result.summary != ABSTENTION or result.probable_causes or result.effective_time_range != capture.window
            or len(observations) != 3 or len(capture.incomplete_evidence) != 1
            or capture.incomplete_evidence[0].status != "unavailable"
            or capture.incomplete_evidence[0].source != RECORDED_HISTORY_SOURCE
            or capture.incomplete_evidence[0].type != "recorded-history-coverage"
            or len({ref.id for ref in refs}) != len(refs)
            or refs != [item.ref() for item in observations] + list(capture.incomplete_evidence)):
        return None
    fault, event, later = observations
    for item in observations:
        if item.target != binding.target or item.source != RECORDED_HISTORY_SOURCE:
            raise PermissionError("Result unavailable")
        provenance = item.history_provenance or item.event_provenance or {}
        if (provenance.get("cluster_uid") != binding.cluster_uid
                or provenance.get("deployment_uid") != binding.deployment_uid
                or (item is not event and provenance.get("namespace_uid") != binding.namespace_uid)):
            raise PermissionError("Result unavailable")
    # The Event has no namespace UID. The Core binds it to the earlier Pod,
    # whose snapshot carries the enrolled namespace and Deployment UIDs.
    earlier_pod = (fault.history_provenance or {}).get("pod_uid")
    if not earlier_pod or (event.event_provenance or {}).get("involved_object_uid") != earlier_pod:
        raise PermissionError("Result unavailable")
    # WP14 recorded_history.state_observation defines these two booleans.
    if ([item.signal for item in observations] != ["recorded-fault-state", "event-observation", "recorded-recovery-state"]
            or fault.facts.get("recorded_fault") is not True
            or event.facts.get("registry_connection_refused") is not True
            or later.facts.get("recorded_recovery") is not True
            or verdict != ["abstain", [fault.id, event.id], [later.id]]
            or not capture.window.start <= fault.collected_at == event.collected_at < later.collected_at <= capture.window.end):
        return None

    def cite(item):
        return Citation(proof.invocation_id, item.id, item.signal, item.source, item.collected_at)

    return History((cite(fault), cite(event)), (cite(later),), capture.window.start, capture.window.end)


async def recorded_intent(question: str) -> str:
    """Offline stand-in for a bounded intent proposal. Never generates claims."""
    normalized = " ".join(question.casefold().split()).removesuffix("?")
    if normalized in {
        "what evidence supports this result", "what evidence supports that",
        "what happened to this workload", "what evidence suggests it recovered",
        "did it recover", "what changed between the two observations",
    }:
        return "explain_history"
    return "abstain"


class BoundResult:
    """Server-held, single-use handle. Only the server supplies owner and policy.

    authorize must check current session, target, result and all cited IDs
    together. Deadlines are absolute values in the injected monotonic clock.
    """

    def __init__(self, binding: Binding, authorize: Callable[[Binding, tuple[str, ...]], bool], *,
                 session_until: float, result_until: float, clock=monotonic):
        owner = binding.owner
        fields = (owner.identity, owner.provider, owner.subject, owner.session, owner.epoch, owner.environment,
                  *owner.tenants, binding.investigation_id, binding.invocation_id, binding.cluster_uid,
                  binding.namespace_uid, binding.deployment_uid)
        if (owner.method != "OIDC" or not isinstance(owner.tenants, tuple) or not owner.tenants or binding.target != TARGET
                or not all(isinstance(value, str) and value.strip() for value in fields)
                or not all(map(math.isfinite, (session_until, result_until)))):
            raise PermissionError("Conversation unavailable")
        self._binding = binding
        self._clock = clock
        self._until = min(session_until, result_until, clock() + 300)
        self._authorize = authorize
        self._history = None
        self._answer = None
        self._closed = False
        self._turns = 0
        self._pending = None
        self._check(owner)

    def close(self):
        self._closed = True
        self._history = self._answer = None
        if self._pending is not None:
            self._pending.cancel()

    def _check(self, owner: Owner):
        if owner != self._binding.owner or self._closed:
            raise PermissionError("Conversation unavailable")
        refs = self._history.supporting + self._history.counter if self._history else ()
        ids = tuple(ref.id for ref in refs)
        try:
            allowed = (self._clock() < self._until and len(ids) == len(set(ids))
                       and all(ref.invocation_id == self._binding.invocation_id for ref in refs)
                       and self._authorize(self._binding, ids) is True and self._clock() < self._until)
        except Exception:
            allowed = False
        if not allowed or self._closed:
            self.close()
            raise PermissionError("Conversation unavailable")

    def read(self, owner: Owner) -> Answer:
        self._check(owner)
        if self._answer is None:
            raise PermissionError("Turn unavailable")
        return self._answer

    def citation(self, owner: Owner, invocation_id: str, evidence_id: str) -> Citation:
        history = self.read(owner).history
        if history and invocation_id == self._binding.invocation_id:
            for ref in history.supporting + history.counter:
                if ref.id == evidence_id:
                    return ref
        raise PermissionError("Citation unavailable")


class Conversation(BoundResult):
    def __init__(self, binding: Binding, result: WorkloadInvestigation, proof: CoreProof,
                 authorize: Callable[[Binding, tuple[str, ...]], bool], *,
                 session_until: float, result_until: float, clock=monotonic):
        super().__init__(binding, authorize, session_until=session_until, result_until=result_until, clock=clock)
        self._history = project(binding, result, proof)
        self._check(binding.owner)

    _limit = 1

    def _budget(self):
        return TURN_SECONDS

    async def _respond(self, owner, question, turn_id):
        if await recorded_intent(question) == "explain_history":
            return Answer(turn_id, "observed",
                          "An earlier image-pull fault and Event were recorded. The later ready snapshot "
                          "weighs against persistence. Cause and current health remain unknown.", self._history)

    async def follow_up(self, owner: Owner, question: str) -> Answer:
        self._check(owner)
        if self._pending is not None or self._turns >= self._limit:
            raise PermissionError("Turn unavailable")
        if not isinstance(question, str) or not 1 <= len(question) <= 256 or not question.strip():
            raise ValueError("Expected one bounded question")
        self._turns += 1
        turn_id = str(uuid4())
        answer = Answer(turn_id, "abstained", "The recorded evidence cannot establish that conclusion.")
        deadline = min(self._until, self._clock() + self._budget())
        if self._history:
            self._pending = asyncio.create_task(self._respond(owner, question, turn_id))
            timeout = asyncio.timeout(deadline - self._clock())
            try:
                async with timeout:
                    proposal = await self._pending
                if timeout.expired():
                    raise TimeoutError("Turn expired")
                if asyncio.current_task().cancelling() or self._pending.cancelling():
                    raise asyncio.CancelledError
            except (asyncio.CancelledError, Exception):
                self.close()
                raise
            finally:
                self._pending = None
            if proposal is not None:
                answer = proposal
        self._check(owner)
        if self._clock() >= deadline:
            self.close()
            raise TimeoutError("Turn expired")
        self._answer = answer
        return answer
