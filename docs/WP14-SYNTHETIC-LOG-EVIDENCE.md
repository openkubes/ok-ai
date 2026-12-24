# WP14 bounded synthetic log evidence

Set the optional registry resource field `synthetic_log` to an object with
`pod`, `pod_uid` and `container` only for the local synthetic
`okai-diagnostics-synthetic/wp14-log` Deployment. The existing source and
resource registry remains authoritative for cluster and Deployment UID.
Only that resource's request presents the exact Deployment UID for the
Producer log option. The same authenticated inventory path, transport and
ADR-021 1.1.0 result types are used.

One exact marker can yield the boolean synthetic startup-blocked fact.
The Producer derives it from a bounded current-container log sample, and
rechecks that the Pod, owner chain and container instance remain in scope.
The private Core digest binds cluster, Deployment, Pod, container instance
and sample/marker times. Neither arbitrary log text nor these private fields
enters the proposal packet or public evidence reference. A ready replica
contradicts the typed finding and yields abstention with supporting and
counter references. Missing, stale, unbound or incomplete observations cannot
support the finding. A bounded sample with no marker is partial, not proof
of absence. Current model-backed installations with a live release policy
reject this synthetic log scope. The local fixture goes directly through
the pinned Core with a fixed synthetic decision. It never builds a proposal
packet or dispatches the log signal to a proposer.

Raw log bytes stay in the Kubernetes/Producer source boundary. Kubernetes
Pod logs are name-addressed; pre/post UID and instance checks protect
publication, not atomic source authorization. The strictly isolated synthetic
Pod name and narrow fixture grant are prerequisites. Do not widen this
scope without an independent UID-scoped source decision. No chart grant,
hosted model use, historical logging, or Console/UAM change is bundled.

Current target authorization for previously stored results and citation
reads remains a separate Console and UAM gate. Preserve the existing
Event-only behavior when the optional resource field is absent.
