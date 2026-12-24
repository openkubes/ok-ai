"""Provision disposable PKI and public bindings for two new WP08 Kind clusters."""
import argparse
import ipaddress
import json
import os
from pathlib import Path
import secrets
import subprocess as sp


def run(*args, data=None):
    return sp.check_output(args, input=data, timeout=30)


def write(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def cert(root, name, san, *, client=False):
    key, crt, req, ext = (root / f"{name}.{suffix}" for suffix in ("key", "crt", "csr", "ext"))
    if key.exists() and crt.exists():
        return
    purpose = "clientAuth" if client else "serverAuth"
    ext.write_text(f"extendedKeyUsage={purpose}\n" + f"subjectAltName={san}\n")
    run("openssl", "req", "-new", "-newkey", "rsa:2048", "-keyout", str(key),
        "-out", str(req), "-noenc", "-subj", "/CN=" + name,
        "-batch", "-quiet")
    run("openssl", "x509", "-req", "-in", str(req), "-CA", str(root / "ca.crt"),
        "-CAkey", str(root / "ca.key"), "-set_serial", "0x" + secrets.token_hex(16),
        "-days", "2", "-extfile", str(ext), "-out", str(crt))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("producer_b_address", help="private B node IPv4 address reachable over the test bridge")
    parser.add_argument("native_profile", type=Path, help="qualified native profile with this lab subject")
    parser.add_argument("console_profile", type=Path, help="qualified Console technical profile")
    args = parser.parse_args()
    root = args.directory.resolve()
    if not ipaddress.IPv4Address(args.producer_b_address).is_private:
        raise ValueError("the fixture requires a private Kind node IP")
    repo = Path(__file__).resolve().parents[2]

    def k(letter, *command):
        context = "kind-okai-wp08-" + letter
        config = root / (letter + ".kubeconfig")
        kube = ("kubectl", "--kubeconfig", str(config), "--context", context, "--request-timeout=12s")
        if not run(*kube, "config", "view", "--minify", "-o", "jsonpath={.clusters[0].cluster.server}").startswith(b"https://127.0.0.1:"):
            raise ValueError("the WP08 fixture requires a local Kind API")
        return run(*kube, *command)

    def secret(letter, ns, name, files):
        if k(letter, "-n", ns, "get", "secret", name, "--ignore-not-found", "-o", "name"):
            return
        k(letter, "-n", ns, "create", "secret", "generic", name,
          *(f"--from-file={key}={root / filename}" for key, filename in files.items()))

    def tls(letter, ns, name, certname, **extra):
        secret(letter, ns, name, {"tls.crt": certname + ".crt", "tls.key": certname + ".key", **extra})

    if not (root / "ca.key").exists():
        run("openssl", "req", "-x509", "-newkey", "rsa:2048", "-keyout", str(root / "ca.key"),
        "-out", str(root / "ca.crt"), "-subj", "/CN=WP08 disposable Kind CA", "-days", "2",
        "-noenc", "-quiet")
    ns = "okai-diagnostics-eval"
    fixture = "okai-diagnostics-synthetic"
    k("a", "apply", "-f", str(repo / "deploy/bootstrap.yaml"))
    cert(root, "facade", "DNS:localhost,DNS:okai-facade.okai-diagnostics-eval.svc.cluster.local,IP:127.0.0.1")
    cert(root, "holmes", "DNS:okai-holmes.okai-diagnostics-eval.svc.cluster.local")
    tls("a", ns, "okai-facade-serving-tls", "facade")
    tls("a", ns, "okai-holmes-serving-tls", "holmes")
    if not (root / "holmes-api-key").exists():
        (root / "holmes-api-key").write_text(secrets.token_urlsafe(32))
    secret("a", ns, "okai-holmes-api-auth", {"apiKey": "holmes-api-key"})
    if not k("a", "-n", ns, "get", "configmap", "okai-holmes-ca", "--ignore-not-found", "-o", "name"):
        k("a", "-n", ns, "create", "configmap", "okai-holmes-ca", f"--from-file=ca.crt={root / 'ca.crt'}")

    registry = {"sources": {}, "resources": []}
    for letter in "ab":
        cluster = "okai-wp08-" + letter
        k(letter, "apply", "-f", str(repo / "deploy/kind/fixture.yaml"))
        if letter == "b":
            k(letter, "-n", fixture, "patch", "deployment", "wp01-healthy", "--patch-file",
              str(repo / "deploy/kind/crash-patch.yaml"))
        server = ("DNS:okai-producer." + fixture + ".svc.cluster.local" if letter == "a"
                  else "IP:" + args.producer_b_address)
        cert(root, "producer-" + letter, server)
        tls(letter, fixture, "okai-producer-tls", "producer-" + letter, **{"client-ca.crt": "ca.crt"})
        cert(root, "producer-client-" + letter, "URI:spiffe://openkubes.local/okai-wp08/facade", client=True)
        tls("a", ns, "okai-facade-producer-" + letter, "producer-client-" + letter,
            **{"ca.crt": "ca.crt"})

        cluster_uid = k(letter, "get", "namespace", "kube-system", "-o", "jsonpath={.metadata.uid}").decode()
        workload_uid = k(letter, "-n", fixture, "get", "deployment", "wp01-healthy",
                         "-o", "jsonpath={.metadata.uid}").decode()
        origin = ("https://okai-producer." + fixture + ".svc.cluster.local:8443" if letter == "a"
                  else f"https://{args.producer_b_address}:30443")
        registry["sources"][cluster] = {"origin": origin, "cluster_uid": cluster_uid}
        registry["resources"].append({"cluster": cluster, "namespace": fixture, "workload": "wp01-healthy",
                                      "kind": "Deployment", "uid": workload_uid})
    write(root / "registry.json", registry)
    if not k("a", "-n", ns, "get", "configmap", "okai-facade-config", "--ignore-not-found", "-o", "name"):
        k("a", "-n", ns, "create", "configmap", "okai-facade-config",
          f"--from-file=registry.json={root / 'registry.json'}",
          f"--from-file=native.json={args.native_profile}", f"--from-file=console.json={args.console_profile}")
    print("Provisioned a disposable CA, two Producer mTLS bindings and two public caller profiles.")


if __name__ == "__main__":
    os.umask(0o077)
    main()
