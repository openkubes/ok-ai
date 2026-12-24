# WP14 recorded synthetic history

The local development profile exercises the existing ADR-021
`investigate_workload` path with two checksummed snapshots in the
Producer inventory representation and one typed Kubernetes Event.
It does not change the Producer or live deployment configuration.
The test fixture is synthetic. It has no standing data-release grant
and cannot dispatch a proposal or a hosted request.

The fixture pin and enrollment are server-owned. Cluster, namespace,
Deployment and Pod ownership must match the capture-time identities.
The same Deployment may have different owned Pods in the two captures.
The Event must be scoped to the first capture's Pod, and event time is
separate from capture time. The verifier checks the recorded content
digest and the fault and recovery evidence. The effective window covers
only the observed historical points. Continuous coverage is unavailable.

The result cites the earlier image-pull observation and, when supported,
the later readiness as counter-evidence that the fault persisted. It
abstains from causal conclusions and does not infer current workload
state. Wrong targets, expired records, missing coverage, replay and
conflicting identities cannot establish a history finding. Withdrawal or
cancellation prevents publication.

The profile is explicitly composed for the reserved Kind fixture with
`RecordedHistory` and `HolmesWorkloadTrial(recorded_history=True)`.
The existing live installation does not select it. No datastore,
retention policy, external route or Console integration is bundled.
Production qualification requires a trusted retained source with
enforced scope, retention and deletion semantics, and the Console/UAM
stored-result and citation authorization boundary.

Run `test_recorded_history` with the existing facade test environment
and pinned Reasoning Core via `WP02_CORE` and `WP02_NODE`. It exercises
the authenticated FastAPI route with a fixed clock and no cluster or
provider access.
