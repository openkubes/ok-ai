# WP14 synthetic Event evidence

Slice 1 uses the existing Producer inventory, authenticated transport, Reasoning Core and ADR-021 1.1.0 event-observation. Enable it per trusted source with the boolean typed_events entry in the existing facade registry. Default and legacy behavior stay unchanged. Enable only with a Producer that projects involvedObjectUid.

The one typed finding reuses kubelet registry-refusal normalization and corroborating ImagePullBackOff status. The authenticated Producer checks the exact Event subject and follows current Deployment → ReplicaSet → Pod ownership by name and UID. The facade requires the authorized source, registered Deployment UID, an owned Pod, and an exact involved Pod UID. It separately records the Event time, inventory sample time and facade capture time. The event proof and typed signal are covered by the Core digest. The enrolled cluster and Deployment UIDs are checked again by the verifier. These private identifiers and raw Event content stay outside the proposal packet. An Event's reporter fields alone do not authenticate its author. A typed Event is corroboration for the bound current Pod, and does not establish historical ownership or prove that every Event was observed.

- Available evidence is a fresh, correctly bound typed observation. The positive image-pull finding must reference it.
- Partial evidence denotes an observed scoped inventory that cannot establish a typed Event, including a successful empty read. It does not imply the event never occurred.
- Unavailable covers skipped or incomplete Event reads, stale snapshots or Events, and invalid identity or time. Retain the coverage receipt when possible. A transport outage or wrong registered source remains a provider error.
- Missing or stale Event support does not establish an image-pull finding. A verified contradictory readiness signal makes the typed image-pull result abstain. The existing symptoms list identifies the supporting and counter-evidence references on this abstention; no probable cause is asserted. Other finding paths retain their existing logic.

## Authorization boundary before Console integration

The facade checks the existing caller policy on start, immediately before sending minimized observations to the proposer, and after the trial before returning a result. This checks the policy the running process actually holds. Static scoped caller configuration remains startup-loaded; a change on disk by itself is not a runtime revocation mechanism. The facade stores no invocation results or citation payloads and exposes no read endpoint for them. The existing model-release gate is independent. This slice makes no change to admitted-token lifetime or UAM policy.

The RC.53 Console BFF separately uses its operator session, server-owned target and start policy before execution and publication. Its retained result and citation GETs reauthorize current session and evidence scope and require the owning session. Target-only withdrawal while that session and scope remain valid does not cause those reads to recheck the start target. Do not expose WP14 evidence in Console based on the existing read path. New Console and UAM must qualify current target authorization on both result and citation reads before integration. Cross-session denial or logout is not a substitute for that test.

Log, metric and historical expansion, Console mapping and hosted model release are outside this slice.
