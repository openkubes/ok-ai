# WP14 development memory observation

This default-off profile accepts only the reserved synthetic Deployment in
Kind A. The local Producer queries a Docker-published loopback port of the
Prometheus image pinned by the OK Observability chart. It asks for one
memory working-set series with a 60-second range. Two or three distinct
current samples are required. The fixture has a 64 MiB container limit
and the development observation reports whether any sample crossed
48 MiB and whether any sample was below it.

The Producer checks the enrolled cluster and Deployment UID, verifies
Pod ownership and current container identity against Kubernetes, and
requires compatible cgroup labels, timestamps and units. It exports
two booleans and identifying metadata, with no samples or arbitrary
labels. OKAI returns partial development EvidenceRefs with separate
supporting and counter-evidence when present. It abstains from causal
diagnoses, including OOM. No proposal packet, hosted request or model
admission is allowed. Live installation rejects the development setting.

These are functional observations with unqualified source provenance.
The disposable scrape identity can read node-level kubelet metrics on
one test node. The development scrape disables kubelet certificate
verification and filters at ingestion. The temporary query port is
bound to loopback and has no per-query authentication. Neither access
path is qualified for a live deployment. Production-grade source
identity, kubelet TLS and scoped query authorization remain separate
gates.
