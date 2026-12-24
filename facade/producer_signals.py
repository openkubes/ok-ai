"""Translate a pinned Observed State Producer snapshot into minimized diagnostic evidence."""
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import re
import ssl
from urllib.parse import quote, urlsplit

import httpx

from app import EvidenceRef, EvidenceStatus
from holmes_trial import Capture, DEVELOPMENT_MEMORY_TYPE, LIVE_REF_SOURCE, Observation, TimeWindow
from wp04b_live import facts_digest

PATH = "/api/console-observed-state/v0alpha2"
PROFILE = "application/json; profile=\"observed.openkubes.io/v0alpha2\""
MAX_AGE = timedelta(seconds=15)
UID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}")
POD_NAME = re.compile(r"[a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?")
CONTAINER_ID = re.compile(r"(containerd|cri-o|docker)://[a-f0-9]{64}")
LOG_HEADER = "X-OpenKubes-Synthetic-Log-Uid"
MEMORY_HEADER = "X-OpenKubes-Synthetic-Memory-Uid"
MEMORY_SOURCE = "prometheus-development-unverified"


@dataclass(frozen=True)
class ProducerSource:
    origin: str
    tls: ssl.SSLContext
    cluster_uid: str
    typed_events: bool = False


@dataclass(frozen=True)
class SyntheticLogRegistration:
    pod: str
    pod_uid: str
    container: str

    def __post_init__(self):
        if (not isinstance(self.pod, str) or not POD_NAME.fullmatch(self.pod)
                or not self.pod.startswith("wp14-log-") or self.container != "fixture"
                or not isinstance(self.pod_uid, str) or not UID.fullmatch(self.pod_uid)):
            raise ValueError("Invalid synthetic log Pod and container registration.")


@dataclass(frozen=True)
class RegisteredResource:
    kind: str
    uid: str
    synthetic_log: SyntheticLogRegistration | None = None
    synthetic_memory: bool = False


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


def log_gap(target, end, status, reason):
    ref = Observation("wp14-log-observation", "log-observation", target, end, "", {}, LIVE_REF_SOURCE)
    return EvidenceRef(id=ref.id, type=ref.signal, source=ref.source, status=status,
                       reason=reason, collected_at=end,
                       uri=ref.uri if status is EvidenceStatus.partial else None)


def log_evidence(target, registration, source, item, row, start, end):
    config = registration.synthetic_log

    def gap(status, reason):
        return None, log_gap(target, end, status, reason)

    if not isinstance(row, dict) or row.get("status") not in ("observed", "partial"):
        return gap(EvidenceStatus.unavailable, "The bounded synthetic log read was unavailable.")
    if row["status"] == "partial":
        return gap(EvidenceStatus.partial, "The bounded sample contained no recognized synthetic log signal.")
    cluster, namespace, deployment = target
    pods = [pod for pod in item["pods"] if (pod["name"], pod["uid"]) == (config.pod, config.pod_uid)]
    if (len(pods) != 1
            or sum((owner["uid"], owner["name"]) == (pods[0]["replicaSetUid"], pods[0]["replicaSet"])
                   for owner in item.get("replicaSets", [])) != 1
            or not any(container["name"] == config.container and container["state"] == "running"
                       for container in pods[0]["containers"])
            or (row.get("namespace"), row.get("deployment"), row.get("deploymentUid"), row.get("pod"),
                row.get("podUid"), row.get("container")) !=
               (namespace, deployment, registration.uid, config.pod, config.pod_uid, config.container)
            or not isinstance(row.get("containerId"), str) or not CONTAINER_ID.fullmatch(row["containerId"])
            or row.get("signal") != "synthetic_startup_blocked"):
        return gap(EvidenceStatus.unavailable, "The synthetic log identity could not be verified.")
    try:
        sample_start, sample_end, marker, started = (
            timestamp(row.get(key)) for key in ("sampleStart", "sampleEnd", "markerAt", "containerStartedAt")
        )
    except (ValueError, TypeError):
        return gap(EvidenceStatus.unavailable, "The synthetic log timestamps were invalid.")
    if (not max(start, sample_start, started) <= marker <= sample_end <= end
            or sample_end - sample_start > timedelta(seconds=32)
            or end - sample_end > MAX_AGE):
        return gap(EvidenceStatus.unavailable, "The synthetic log evidence was outside the bounded window.")
    facts = {"synthetic_startup_blocked": True}
    binding = {"cluster": cluster, "cluster_uid": source.cluster_uid, "namespace": namespace,
               "deployment": deployment, "deployment_uid": registration.uid, "pod": config.pod,
               "pod_uid": config.pod_uid, "container": config.container, "container_id": row["containerId"],
               "container_started_at": started.isoformat(), "marker_at": marker.isoformat(),
               "sample_start": sample_start.isoformat(), "sample_end": sample_end.isoformat()}
    digest = facts_digest({**facts, "log_provenance": binding})
    return Observation("wp14-log-observation", "log-observation", target, sample_end, digest,
                       facts, LIVE_REF_SOURCE, log_provenance=binding), None


def memory_reference(target, role, status, reason, collected_at):
    cluster, namespace, workload = (quote(value, safe="") for value in target)
    uri = f"k8s://{cluster}/namespaces/{namespace}/workloads/{workload}/{DEVELOPMENT_MEMORY_TYPE}/{role}"
    return EvidenceRef(id=f"wp14-memory-{role}", type=DEVELOPMENT_MEMORY_TYPE, source=MEMORY_SOURCE,
                       status=status, reason=reason, collected_at=collected_at,
                       uri=uri if status is EvidenceStatus.partial else None)


def memory_evidence(target, registration, item, row, start, end):
    def gap(reason, status=EvidenceStatus.unavailable):
        return (memory_reference(target, "gap", status, reason, end),)

    if not isinstance(row, dict) or row.get("status") != "observed":
        if isinstance(row, dict) and row.get("status") == "partial":
            return gap("Development memory series lacked fresh, complete samples.", EvidenceStatus.partial)
        return gap("The development memory source was unavailable.")
    _, namespace, deployment = target
    identity = (row.get("namespace"), row.get("deployment"), row.get("deploymentUid"), row.get("container"))
    pods = [pod for pod in item["pods"] if (pod["name"], pod["uid"]) == (row.get("pod"), row.get("podUid"))]
    if (identity != (namespace, deployment, registration.uid, "fixture") or len(pods) != 1
            or not any(container["name"] == "fixture" and container["state"] == "running"
                       for container in pods[0]["containers"])
            or row.get("unit") != "bytes" or row.get("source") != MEMORY_SOURCE):
        return gap("Development memory target binding or units were invalid.")
    try:
        first, last = (timestamp(row.get(key)) for key in ("firstAt", "lastAt"))
    except (TypeError, ValueError):
        return gap("Development memory timestamps were invalid.")
    if (type(row.get("sampleCount")) is not int or row["sampleCount"] not in (2, 3)
            or not max(start, end - timedelta(seconds=62)) <= first < last <= end
            or end - last > timedelta(seconds=27)
            or type(row.get("high")) is not bool or type(row.get("low")) is not bool
            or not (row["high"] or row["low"])):
        return gap("Development memory samples were stale or insufficient.", EvidenceStatus.partial)
    notes = []
    if row["high"]:
        notes.append(memory_reference(target, "support", EvidenceStatus.partial, (
            "Development source. At least one sample reached the fixture threshold of 48 MiB. "
            "Source provenance is unqualified."
        ), last))
    if row["low"]:
        notes.append(memory_reference(target, "counter", EvidenceStatus.partial, (
            "Development source. At least one sample was below the fixture threshold of 48 MiB. "
            "Source provenance is unqualified."
        ), last))
    return tuple(notes)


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
        if any(resource.synthetic_log is not None and
               (resource.kind != "Deployment" or (namespace, workload) != ("okai-diagnostics-synthetic", "wp14-log")
                or not UID.fullmatch(resource.uid))
               for (_, namespace, workload), resource in self.registrations.items()):
            raise ValueError("Synthetic log registration is outside the local fixture scope.")
        if any(type(resource.synthetic_memory) is not bool or
               (resource.synthetic_memory and (resource.kind != "Deployment" or resource.synthetic_log is not None
                or target != ("okai-wp06-a", "okai-diagnostics-synthetic", "wp14-metrics")
                or not UID.fullmatch(resource.uid)))
               for target, resource in self.registrations.items()):
            raise ValueError("Synthetic memory registration is outside the retained Kind fixture scope.")

    async def __call__(self, target, time_range, duration):
        cluster, namespace, workload = target
        registration = self.registrations[target]
        source = self.sources[cluster]
        end = datetime.now(timezone.utc)
        if time_range == "P730D":
            capture = self.capture(target, end - duration, end, [])
            if registration.synthetic_memory:
                ref = memory_reference(target, "gap", EvidenceStatus.unavailable, "Historical metrics are outside this development profile.", end)
                return Capture(capture.window, capture.observations, (ref,))
            return capture
        headers = {"X-OpenKubes-Cluster-Identity": "v1", "X-OpenKubes-Workload-Inventory": "v1"}
        if registration.synthetic_log is not None:
            headers[LOG_HEADER] = registration.uid
        if registration.synthetic_memory:
            headers[MEMORY_HEADER] = registration.uid
        async with httpx.AsyncClient(verify=source.tls, trust_env=False, follow_redirects=False, timeout=4) as session:
            async with session.stream("GET", source.origin + PATH, headers=headers) as response:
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
            reason = "The Producer snapshot was stale or unavailable."
            gaps = []
            if typed_events:
                gaps.append(event_gap(target, end, EvidenceStatus.unavailable, reason))
            if registration.synthetic_log is not None:
                gaps.append(log_gap(target, end, EvidenceStatus.unavailable, reason))
            if registration.synthetic_memory:
                gaps.append(memory_reference(target, "gap", EvidenceStatus.unavailable, reason, end))
            return Capture(capture.window, capture.observations, tuple(gaps))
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
        observations = list(capture.observations)
        gaps = []
        if typed_events:
            event, incomplete = event_evidence(target, source, item, observed, start, end)
            if event is not None:
                observations.append(event)
            else:
                gaps.append(incomplete)
        if registration.synthetic_log is not None:
            log, incomplete = log_evidence(target, registration, source, item, data.get("workloadLog"), start, end)
            if log is not None:
                observations.append(log)
            else:
                gaps.append(incomplete)
        if registration.synthetic_memory:
            gaps.extend(memory_evidence(target, registration, item, data.get("workloadMemory"), start, end))
        return Capture(capture.window, tuple(observations), tuple(gaps))

    @staticmethod
    def capture(target, start, end, signals, observed=None):
        values = [("coverage", {"window_covered": bool(signals)}), *signals]
        return Capture(TimeWindow(start=start, end=end), tuple(
            Observation("wp04b-" + kind, kind, target, observed if signals else end,
                        facts_digest(facts), facts, LIVE_REF_SOURCE)
            for kind, facts in values
        ))
