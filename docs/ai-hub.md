# OpenKubes One AI Hub

## Purpose and first delivery

Help an operator investigate one workload using evidence. Start in Console with one synthetic Pod investigation. Show a claim with verifiable evidence and abstain when evidence is insufficient. Verify session isolation and that cancellation or a deadline leaves no pending result. The fixture uses no live cluster access or model endpoint. Record the tested revision, scope, and result on the delivery issue.

Console owns its UI, backend, identity integration, sessions, and results. Fleet and Portal retain their own execution, identity, and data-release boundaries. Core platform operations continue when AI is disabled or unavailable.

## Four capabilities

| Capability | Smallest useful scope |
| --- | --- |
| Ask OK AI | Deliver the Console investigation above. Enable a live reader only after access and evidence-release checks pass. |
| AI Coding | When a consumer needs it, run one replaceable adapter in an accepted DeveloperWorkspace profile and return a patch for human review. Workspace owns isolation, lifecycle, policy, storage, and readiness. |
| AI Operations | Reuse the read-only diagnostics HTTP/OpenAPI contract and stub. A future proposal may enter protected human review as an untrusted candidate. |
| MCP Toolkit | For a named consumer, expose a small allowlist from an existing API with equivalent authorization and denial. Core operations continue with the adapter disabled. |

## Trust and ownership

Use platform identity and authorization for live reads. Check the effective reader, assigned scope, target identity, freshness, and revocation. Keep credentials with the authorized provider. Model data release requires its own policy decision. Keep audit, tool trace, diagnostic results, and raw evidence under their existing access and retention rules. Anonymous documentation assistance stays in a separate trust domain with approved public sources.

Agents can suggest changes. Platform owners retain policy, authorization, deterministic execution, reconciliation, recovery, and independent verification. Agent and MCP identities have no protected-write, grant, or merge authority. A future protected path must preserve exact human approval, single-use authorization, and atomic acceptance. ADR-035 remains Proposed.

Infrastructure owns shared inference under ADR-005. Reuse an approved endpoint when a measured workload needs one. Keep CPU-only operation available and qualify one GPU before distributed inference. The read-only diagnostics ADR remains Draft. Existing platform ADRs govern identity, workspace readiness, secrets, and operational acceptance.

## Changes and evidence

Reuse the smallest piece that satisfies a tested need. An accepted OKAI-specific architectural decision belongs in a short Markdown ADR when the decision is made. Platform ADRs remain with their current owners. Implementation PRs belong in the repository that owns the code. Cite the tested scope, revision, and evidence before claiming acceptance.

[Platform ADRs](https://github.com/openkubes/openkubes/tree/f0ed774654b6ef1ad8f3a828aeed3861d05f131e/architecture/decisions) · [Contributing](../README.md#contribution-standard)
