"""One pinned synthetic timeline over the existing Producer evidence shape."""

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
import re
from types import SimpleNamespace

from app import EvidenceRef, EvidenceStatus, TimeWindow
from holmes_trial import Capture, Observation, RECORDED_HISTORY_SOURCE
from producer_signals import UID, deployment_signals, event_evidence, exact_item, timestamp
from wp04b_live import facts_digest

TARGET = ("okai-wp06-a", "okai-diagnostics-synthetic", "wp14-history")
SCHEMA = "openkubes.workload-inventory/v1"
LIMIT = 16 * 1024
RETENTION = timedelta(minutes=15)
MAX_SPAN = timedelta(minutes=5)


def capture_state(snapshot, target, cluster_uid, namespace_uid, deployment_uid):
    cluster, namespace, workload = target
    inventory = snapshot["workloadInventory"]
    if (snapshot["clusterIdentity"]["kubeSystemUid"] != cluster_uid or snapshot["namespaceUid"] != namespace_uid
            or inventory["clusterId"] != f"cluster-{cluster}" or inventory["schema"] != SCHEMA
            or inventory["status"] != "observed" or len(inventory["deployments"]) != 1):
        raise ValueError("Recorded source identity or coverage differs from enrollment")
    item = exact_item(inventory["deployments"], namespace, workload)
    if item["uid"] != deployment_uid or len(item["pods"]) != 1 or len(item["replicaSets"]) != 1:
        raise ValueError("Recorded workload identity or ownership differs")
    pod, = item["pods"]
    owner, = item["replicaSets"]
    if ((owner["name"], owner["uid"]) != (pod["replicaSet"], pod["replicaSetUid"])
            or not all(isinstance(uid, str) and UID.fullmatch(uid) for uid in (pod["uid"], owner["uid"]))):
        raise ValueError("Recorded Pod does not resolve to its captured owner")
    return timestamp(inventory["observedAt"]), item, pod


def state_observation(phase, target, stamp, item, pod, cluster_uid, namespace_uid):
    signals = dict(deployment_signals(item, stamp, stamp, typed_events=True))
    deployment, container = signals["deployment-status"], signals["pod-status"]
    desired, ready = deployment["desired_replicas"], deployment["ready_replicas"]
    if phase == "fault":
        fact = desired > 0 and ready < desired and container["waiting_reason"] == "ImagePullBackOff"
    else:
        fact = desired > 0 and ready == desired and container["waiting_reason"] == "Running"
    facts = {f"recorded_{phase}": fact}
    binding = {
        "cluster": target[0], "cluster_uid": cluster_uid, "namespace": target[1], "namespace_uid": namespace_uid,
        "deployment": target[2], "deployment_uid": item["uid"], "pod_uid": pod["uid"],
        "replica_set_uid": pod["replicaSetUid"], "captured_at": stamp.isoformat(),
    }
    return Observation(
        f"wp14-history-{phase}", f"recorded-{phase}-state", target, stamp,
        facts_digest({**facts, "history_provenance": binding}), facts, RECORDED_HISTORY_SOURCE,
        history_provenance=binding,
    )


class RecordedHistory:
    """An explicitly composed development fixture, never a live source."""

    def __init__(self, path: Path, digest: str, *, cluster_uid: str, namespace_uid: str, deployment_uid: str,
                 now=lambda: datetime.now(timezone.utc)):
        if not re.fullmatch(r"[a-f0-9]{64}", digest) or not all(
            isinstance(uid, str) and UID.fullmatch(uid) for uid in (cluster_uid, namespace_uid, deployment_uid)
        ):
            raise ValueError("Recorded history requires pinned source and target identities")
        self.path, self.digest = path, digest
        self.cluster_uid, self.namespace_uid, self.deployment_uid = cluster_uid, namespace_uid, deployment_uid
        self.now = now

    async def __call__(self, target, time_range, duration):
        if target != TARGET:
            raise ValueError("Target is outside the recorded history enrollment")
        end = self.now()
        start = end - min(duration, RETENTION)

        def gap(reason, window=TimeWindow(start=end, end=end), observations=()):
            ref = EvidenceRef(
                id="wp14-history-coverage", type="recorded-history-coverage", source=RECORDED_HISTORY_SOURCE,
                status=EvidenceStatus.unavailable, reason=reason, collected_at=window.end,
            )
            return Capture(window, tuple(observations), (ref,))

        if duration > RETENTION:
            return gap("Recorded synthetic history does not cover the requested interval.")
        try:
            with self.path.open("rb") as source:
                raw = source.read(LIMIT + 1)
            if len(raw) > LIMIT or sha256(raw).hexdigest() != self.digest:
                raise ValueError("Recorded fixture does not match the preapproved checksum")
            envelope = json.loads(raw)
            if envelope["profile"] != RECORDED_HISTORY_SOURCE:
                raise ValueError("Not a recorded synthetic history fixture")
            first, last = [
                capture_state(item, target, self.cluster_uid, self.namespace_uid, self.deployment_uid)
                for item in envelope["captures"]
            ]
            earlier, later = first[0], last[0]
            if not start <= earlier < later <= end or later - earlier > MAX_SPAN:
                return gap("Recorded captures are outside retention or have invalid ordering.")
            events, later_events = first[2]["events"], last[2]["events"]
            if not isinstance(events, list) or not isinstance(later_events, list) or len(events) > 1 or later_events:
                return gap("Recorded Event coverage is ambiguous or includes replay.")
            observations = tuple(
                state_observation(phase, target, stamp, item, pod, self.cluster_uid, self.namespace_uid)
                for phase, (stamp, item, pod) in zip(("fault", "recovery"), (first, last))
            )
            event, _ = event_evidence(target, SimpleNamespace(cluster_uid=self.cluster_uid), first[1],
                                      earlier, start, earlier)
            historical_window = TimeWindow(start=earlier, end=later)
            if event is None:
                return gap("No eligible typed Event is retained for the first capture.", historical_window, observations)
            event_time = timestamp(event.event_provenance["event_time"])
            # Retained points establish only when observations exist, never continuous coverage.
            historical_window = TimeWindow(start=event_time, end=later)
            event = replace(event, id="wp14-history-event", source=RECORDED_HISTORY_SOURCE)
            return gap("Recorded synthetic points do not establish continuous coverage.",
                       historical_window, (observations[0], event, observations[1]))
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            return gap("Recorded synthetic history could not be verified.")
