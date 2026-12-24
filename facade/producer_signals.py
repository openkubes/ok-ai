"""Translate a pinned Observed State Producer snapshot into minimized diagnostic evidence."""
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import re
import ssl
from urllib.parse import urlsplit

import httpx

from app import EvidenceRef, EvidenceStatus
from holmes_trial import Capture, LIVE_REF_SOURCE, Observation, TimeWindow
from wp04b_live import facts_digest

PATH = "/api/console-observed-state/v0alpha2"
PROFILE = "application/json; profile=\"observed.openkubes.io/v0alpha2\""
MAX_AGE = timedelta(seconds=15)
UID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}")


@dataclass(frozen=True)
class ProducerSource:
    origin: str
    tls: ssl.SSLContext
    cluster_uid: str
    typed_events: bool = False


@dataclass(frozen=True)
class RegisteredResource:
    kind: str
    uid: str


def timestamp(value):
    stamp = datetime.fromisoformat(value)
    if stamp.utcoffset() is None:
        raise ValueError("Producer observation has no timezone")
    return stamp


def exact_item(items, namespace, name):
    matches = [item for item in items if (item["namespace"], item["name"]) == (namespace, name)]
    if len(matches) != 1:
        raise ValueError("Producer target identity is missing or ambiguous")
    return matches[0]


def usable_count(value):
    return type(value) is int and 0 <= value <= 10000


def deployment_signals(item, start, end, *, typed_events=False):
    desired, ready = item.get("desiredReplicas"), item.get("readyReplicas")
    if not usable_count(desired) or not usable_count(ready) or len(item["pods"]) != 1:
        return []
    pod, = item["pods"]
    if len(pod["containers"]) != 1:
        return []
    container, = pod["containers"]
    reasons = {"CrashLoopBackOff", "ImagePullBackOff"}
    reason = "Running" if container["state"] == "running" else container.get("reason")
    reason = reason if reason in reasons | {"Running"} else "Unknown"
    restarts, previous_exit = container.get("restartCount"), container.get("previousExitCode")
    if not usable_count(restarts):
        return []
    pod_facts = {"waiting_reason": reason, "restart_count": restarts}
    if usable_count(previous_exit):
        pod_facts["exit_code"] = previous_exit
    signals = [("deployment-status", {"desired_replicas": desired, "ready_replicas": ready}),
               ("pod-status", pod_facts)]
    for event in ([] if typed_events else (pod.get("events") or [])):
        if (event.get("registryConnectionRefused") is True
                and start <= timestamp(event["observedAt"]) <= end):
            signals.append(("event-observation", {"registry_connection_refused": True}))
            break
    return signals


def event_gap(target, observed, status, reason):
    ref = Observation("wp04b-event-observation", "event-observation", target, observed,
                      "", {}, LIVE_REF_SOURCE)
    return EvidenceRef(id=ref.id, type=ref.signal, source=ref.source, status=status,
                       reason=reason, collected_at=observed,
                       uri=ref.uri if status is EvidenceStatus.partial else None)


def event_evidence(target, source, item, snapshot_time, start, end):
    """Use one unambiguous refusal from the authenticated Producer's owned Pod."""
    cluster, namespace, deployment = target

    def incomplete(status, reason):
        return None, event_gap(target, end, status, reason)

    pods = item["pods"]
    if len(pods) != 1 or len(pods[0]["containers"]) != 1:
        return incomplete(EvidenceStatus.partial, "A single observed workload container is required.")
    pod, = pods
    projected_sets = item.get("replicaSets")
    if not isinstance(projected_sets, list) or any(not isinstance(owner, dict) for owner in projected_sets):
        return incomplete(EvidenceStatus.unavailable, "Event ownership could not be verified.")
    replica_sets = [owner for owner in projected_sets
                    if (owner.get("name"), owner.get("uid")) == (pod.get("replicaSet"), pod.get("replicaSetUid"))]
    if len(replica_sets) != 1 or any(not isinstance(value, str) or not UID.fullmatch(value)
                                    for value in (source.cluster_uid, item["uid"], pod.get("uid"), pod.get("replicaSetUid"))):
        return incomplete(EvidenceStatus.unavailable, "Event ownership could not be verified.")
    events = pod.get("events")
    if events is None:
        return incomplete(EvidenceStatus.unavailable, "The scoped Event read was incomplete or unavailable.")
    if not isinstance(events, list) or len(events) > 20 or any(not isinstance(event, dict) for event in events):
        return incomplete(EvidenceStatus.unavailable, "The scoped Event read was invalid.")
    candidates = [event for event in events if event.get("registryConnectionRefused") is True]
    if not candidates:
        return incomplete(EvidenceStatus.partial, "No typed registry-refusal Event was observed in the scoped read.")
    seen = set()
    fresh = []
    for event in candidates:
        event_uid = event.get("uid")
        if (event.get("involvedObjectUid") != pod["uid"] or not isinstance(event_uid, str)
                or not UID.fullmatch(event_uid) or event_uid in seen or event.get("type") != "Warning"
                or event.get("reason") not in ("Failed", "ErrImagePull")):
            return incomplete(EvidenceStatus.unavailable, "Event identity or typing could not be verified.")
        seen.add(event_uid)
        try:
            event_time = timestamp(event.get("observedAt"))
        except (TypeError, ValueError):
            return incomplete(EvidenceStatus.unavailable, "Event time could not be verified.")
        if event_time > end:
            return incomplete(EvidenceStatus.unavailable, "Event time is later than the capture.")
        if max(start, end - MAX_AGE) <= event_time:
            fresh.append((event_time, event_uid))
    if not fresh:
        return incomplete(EvidenceStatus.unavailable, "Typed Event observations were outside the fresh evidence window.")

    event_time, event_uid = max(fresh)
    binding = {"cluster": cluster, "cluster_uid": source.cluster_uid, "namespace": namespace,
               "deployment": deployment, "deployment_uid": item["uid"], "involved_object_uid": pod["uid"],
               "event_uid": event_uid, "event_time": event_time.isoformat(),
               "snapshot_time": snapshot_time.isoformat(), "capture_time": end.isoformat()}
    facts = {"registry_connection_refused": True}
    digest = facts_digest({**facts, "event_provenance": binding})
    return Observation("wp04b-event-observation", "event-observation", target, end,
                       digest, facts, LIVE_REF_SOURCE, binding), None


class ProducerSignals:
    def __init__(self, sources, registrations):
        self.sources = dict(sources)
        self.registrations = dict(registrations)
        for source in self.sources.values():
            origin = urlsplit(source.origin)
            if (origin.scheme != "https" or not origin.hostname or origin.username is not None
                    or origin.path or origin.query or origin.fragment or not source.cluster_uid
                    or not source.tls.check_hostname or source.tls.verify_mode != ssl.CERT_REQUIRED):
                raise ValueError("Producer source requires a pinned, verified HTTPS origin")
        if len({s.cluster_uid for s in self.sources.values()}) != len(self.sources):
            raise ValueError("Producer cluster UIDs must be distinct")
        if any(cluster not in self.sources or resource.kind not in {"Deployment", "Service"} or not resource.uid
               for (cluster, _, _), resource in self.registrations.items()):
            raise ValueError("Producer target registration has no trusted source or workload UID")

    async def __call__(self, target, time_range, duration):
        cluster, namespace, workload = target
        registration = self.registrations[target]
        source = self.sources[cluster]
        end = datetime.now(timezone.utc)
        if time_range == "P730D":
            return self.capture(target, end - duration, end, [])
        async with httpx.AsyncClient(verify=source.tls, trust_env=False, follow_redirects=False, timeout=4) as session:
            async with session.stream("GET", source.origin + PATH, headers={
                "X-OpenKubes-Cluster-Identity": "v1", "X-OpenKubes-Workload-Inventory": "v1",
            }) as response:
                if response.status_code != 200 or response.headers.get("content-type") != PROFILE:
                    raise ValueError("Producer snapshot unavailable")
                body = bytearray()
                async for part in response.aiter_bytes():
                    body.extend(part)
                    if len(body) > 1024 * 1024:
                        raise ValueError("Producer snapshot exceeds its bound")
        data = json.loads(body)["data"]
        inventory = data["workloadInventory"]
        if (data["clusterIdentity"]["kubeSystemUid"] != source.cluster_uid
                or inventory["clusterId"] != f"cluster-{cluster}"
                or inventory["schema"] != "openkubes.workload-inventory/v1"):
            raise ValueError("Producer cluster identity differs from its registration")
        end = datetime.now(timezone.utc)
        start = end - duration
        typed_events = registration.kind == "Deployment" and source.typed_events
        observed = timestamp(inventory["observedAt"]) if inventory["status"] == "observed" else None
        if observed is None or not max(start, end - MAX_AGE) <= observed <= end:
            capture = self.capture(target, start, end, [])
            if typed_events:
                gap = event_gap(target, end, EvidenceStatus.unavailable, "The Producer snapshot was stale or unavailable.")
                return Capture(capture.window, capture.observations, (gap,))
            return capture
        if registration.kind == "Service":
            item = exact_item(inventory.get("services", []), namespace, workload)
            if item["status"] != "observed":
                return self.capture(target, start, end, [])
            if item["uid"] != registration.uid:
                raise ValueError("Producer Service UID differs from its registration")
            observed = timestamp(item["observedAt"])
            endpoints = item["readyEndpoints"]
            signals = [("service-endpoints", {"endpoints": endpoints})] if usable_count(endpoints) else []
        else:
            item = exact_item(inventory["deployments"], namespace, workload)
            if item["uid"] != registration.uid:
                raise ValueError("Producer Deployment UID differs from its registration")
            signals = deployment_signals(item, start, end, typed_events=source.typed_events)
        if not max(start, end - MAX_AGE) <= observed <= end:
            signals = []
        capture = self.capture(target, start, end, signals, observed)
        if not typed_events:
            return capture
        event, incomplete = event_evidence(target, source, item, observed, start, end)
        if event is not None:
            return Capture(capture.window, (*capture.observations, event))
        return Capture(capture.window, capture.observations, (incomplete,))

    @staticmethod
    def capture(target, start, end, signals, observed=None):
        values = [("coverage", {"window_covered": bool(signals)}), *signals]
        return Capture(TimeWindow(start=start, end=end), tuple(
            Observation("wp04b-" + kind, kind, target, observed if signals else end,
                        facts_digest(facts), facts, LIVE_REF_SOURCE)
            for kind, facts in values
        ))
