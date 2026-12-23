# OpenKubes One AI Hub

## Purpose and first delivery

Help an operator investigate one workload using evidence. Start in Console with one synthetic Pod investigation. Show a claim with verifiable evidence and abstain when evidence is insufficient. Verify session isolation and that cancellation or a deadline leaves no pending result. The fixture uses no live cluster access or model endpoint. Record the tested revision, scope, and result on the delivery issue. The next offline increment exercises the same Console UI and session boundary against the existing ADR-021 Profile B workload investigation over loopback HTTP. The Console verifies the returned target and synthetic evidence references, then checks claims against its recorded fixture.

Console owns its UI, backend, identity integration, sessions, and results. Fleet and Portal retain their own execution, identity, and data-release boundaries. Core platform operations continue when AI is disabled or unavailable.

## Four capabilities

| Capability | Smallest useful scope |
| --- | --- |
| Ask OK AI | Deliver the Console investigation above. Enable a live reader only after access and evidence-release checks pass. |
| AI Coding | When a consumer needs it, run one replaceable adapter in an accepted DeveloperWorkspace profile and return a patch for human review. Workspace owns isolation, lifecycle, policy, storage, and readiness. |
| AI Operations | Reuse ADR-021 revision 4, its normative OpenAPI 1.1.0, and the existing Profile B stub. A future proposal may enter protected human review as an untrusted candidate. |
| MCP Toolkit | For a named consumer, expose a small allowlist from an existing API with equivalent authorization and denial. Core operations continue with the adapter disabled. |

## Trust and ownership

Use platform identity and authorization for live reads. Check the effective reader, assigned scope, target identity, freshness, and revocation. Keep credentials with the authorized provider. Model data release requires its own policy decision. Keep audit, tool trace, diagnostic results, and raw evidence under their existing access and retention rules. Anonymous documentation assistance stays in a separate trust domain with approved public sources.

Agents can suggest changes. Platform owners retain policy, authorization, deterministic execution, reconciliation, recovery, and independent verification. Agent and MCP identities have no protected-write, grant, or merge authority. A future protected path must preserve exact human approval, single-use authorization, and atomic acceptance. ADR-035 remains Proposed.

Infrastructure owns shared inference under ADR-005. Reuse an approved endpoint when a measured workload needs one. Keep CPU-only operation available and qualify one GPU before distributed inference. ADR-021 revision 4 is accepted. Its offline conformance evidence covers both provider profiles, measured Talos, and static RKE2. Live diagnostics require an authenticated consumer, explicit operation and target grants, and Console evidence-release approval. The optional Kestra orchestration proof of concept stays separate from this delivery.

## Changes and evidence

Reuse the smallest piece that satisfies a tested need. An accepted OKAI-specific architectural decision belongs in a short Markdown ADR when the decision is made. Platform ADRs remain with their current owners. Implementation PRs belong in the repository that owns the code. Cite the tested scope, revision, and evidence before claiming acceptance.

[Platform ADRs](https://github.com/openkubes/openkubes/tree/f0ed774654b6ef1ad8f3a828aeed3861d05f131e/architecture/decisions) · [Accepted ADR-021](https://github.com/openkubes/openkubes/blob/14189964cc496330a835d7fa1e1cbf3b6c997e48/architecture/decisions/ADR-Platform-021-read-only-platform-diagnostics-contract.md) · [Contract acceptance](https://github.com/openkubes/ok-ai/issues/2#issuecomment-7974207590) · [Contributing](../README.md#contribution-standard)
