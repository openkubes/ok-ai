"""Compose the reviewed Producer, caller verifier, Holmes and release guard."""
from contextlib import ExitStack
from hashlib import sha256
from pathlib import Path
import re
import secrets
import ssl
import socket

import uvicorn

from app import AGENT_TIMEOUT, app
from consumer_auth import ConsumerAuth
from holmes_trial import HolmesChat, HolmesWorkloadTrial, LIVE_REF_SOURCE, install_workload_trial, verifier
from producer_signals import ProducerSignals, ProducerSource, RegisteredResource
from wp04b_live import ModelRelease, read_json, stop_unconfirmed

ROOT = Path("/run/okai")
HOLMES = "https://okai-holmes.okai-diagnostics-eval.svc.cluster.local:80"
SOURCE_NAME = re.compile(r"[a-z0-9][a-z0-9-]{0,62}")


def verify_core(directory):
    for line in Path(__file__).with_name("core.sha256").read_text().splitlines():
        digest, name = line.split()
        if sha256((directory / name).read_bytes()).hexdigest() != digest:
            raise ValueError(f"Reasoning Core file failed its published pin: {name}")


def source_registry(root):
    registry = read_json(root / "config/registry.json")
    sources = {}
    resources = {}
    for cluster, source in registry["sources"].items():
        if not SOURCE_NAME.fullmatch(cluster):
            raise ValueError("invalid Producer source name")
        identity = root / "producers" / cluster
        tls = ssl.create_default_context(cafile=str(identity / "ca.crt"))
        tls.load_cert_chain(identity / "tls.crt", identity / "tls.key")
        sources[cluster] = ProducerSource(source["origin"], tls, source["cluster_uid"])
    for row in registry["resources"]:
        target = (row["cluster"], row["namespace"], row["workload"])
        if target in resources:
            raise ValueError("ambiguous target registration")
        resources[target] = RegisteredResource(row["kind"], row["uid"])
    if not sources or not resources:
        raise ValueError("the installation requires an explicit source and workload registry")
    return ProducerSignals(sources, resources)


class PrivateListeners:
    """Select the preloaded caller profile from the receiving socket, never a request header."""

    def __init__(self, application, console, native):
        self.application = application
        self.profiles = {8080: console, 8081: native}

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            address = scope.get("server")
            profile = self.profiles.get(address[1]) if address else None
            scope = dict(scope, **{"okai.consumer_auth": profile})
        await self.application(scope, receive, send)


def create_app(root=ROOT, epoch_path=Path("/tmp/okai-epoch")):
    native = ConsumerAuth.from_file(str(root / "config/native.json"))
    console = ConsumerAuth.from_file(str(root / "config/console.json"))
    if (native.audience != "openkubes-diagnostics" or console.audience != "okai-wp04b"
            or set(console.investigation_targets) != {"console-wp04b"}
            or native.issuer == console.issuer
            or set(native.investigation_targets) & set(console.investigation_targets)):
        raise ValueError("native and Console caller profiles must be distinct")
    collector = source_registry(root)
    grants = set()
    for profile in (native, console):
        if (profile.max_token_lifetime != 60 or profile.grants
                or not profile.investigation_targets):
            raise ValueError("require dedicated 60-second investigation-only caller profiles")
        for subject, targets in profile.investigation_targets.items():
            for target in targets:
                if target not in collector.registrations:
                    raise ValueError("caller target has no trusted Producer")
                if profile is native and collector.registrations[target].kind != "Deployment":
                    raise ValueError("native caller is limited to Deployment targets")
                grants.add((subject, target, "PT1H"))
                if profile is console:
                    grants.add((subject, target, "P730D"))

    tls = ssl.create_default_context(cafile=str(root / "holmes-ca/ca.crt"))
    bearer = (root / "holmes-auth/api-key").read_text().strip()
    if not bearer or any(x.isspace() for x in bearer):
        raise ValueError("invalid provider service credential")
    core = root / "core"
    verify_core(core)
    epoch = secrets.token_hex(24)
    release = ModelRelease(root / "release/release.json", epoch, target_grants=grants)
    trial = HolmesWorkloadTrial(
        target_grants=grants, release_grants=grants, collect=collector,
        propose=HolmesChat(origin=HOLMES, model="okai-sonnet55", bearer=bearer,
                           tls_context=tls, stop_runtime=stop_unconfirmed),
        verify=verifier("/usr/local/bin/node", str(core / "verify.mjs"), source=LIVE_REF_SOURCE),
        timeout=AGENT_TIMEOUT, live_release=release,
    )
    install_workload_trial(app, trial, evaluation_only=True)
    epoch_path.write_text(epoch + "\n")
    return PrivateListeners(app, console, native)


if __name__ == "__main__":
    config = uvicorn.Config(create_app(), access_log=False,
                            ssl_certfile=str(ROOT / "serving/tls.crt"),
                            ssl_keyfile=str(ROOT / "serving/tls.key"),
                            timeout_graceful_shutdown=15, proxy_headers=False)
    with ExitStack() as stack:
        listeners = []
        for port in (8080, 8081):
            listener = stack.enter_context(socket.socket())
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind(("0.0.0.0", port))
            listeners.append(listener)
        uvicorn.Server(config).run(sockets=listeners)
