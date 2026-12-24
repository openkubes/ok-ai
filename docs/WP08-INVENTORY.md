# WP08 source inventory and ownership

Platform reviewed source `83b9b6a577c251ae29d9f8e33620995de8eb3b86` and merged main
`c49abcc3b6feb98923742d679c545d9bf6c40b49` have the same tree
`7f5852054d7e77d2c9a9f56f1c502ec036702e39`. The client baselines are Console
`3445901d033b9bd3e02c59c5b5d53ddd67768c1c` (reviewed `fb4dbe3c`) and OK Fleet
`baa49a497f802c85b1065bb05da3639013dbbee8` (reviewed `4ea7521`).
OKAI starts at `d58cfed6cdf35b445de260c196ecb75717e882dd`.

| Platform source | Owner and dependency decision |
| --- | --- |
| `platform/ai/platform-diagnostics/profiles/kagent/facade` | OKAI. Import runtime, collector/Producer adapter, evaluation transport, verification glue, fixtures and tests. Build directly from locked dependencies. The previously signed pilot copied files onto an older image and predated the Producer-backed composition. |
| `platform/ai/platform-diagnostics/profiles/kagent` | OKAI reference Profile A. Import its deployment, model/tool definitions, RBAC and RKE2/Talos conformance suite as a separate optional profile. The historical chart remains a Profile A reference. |
| `platform/ai/platform-diagnostics/contract`, its MCP adapter and contract tests, plus `profiles/stub` | Platform. ADR-021 and OpenAPI 1.1.0 remain authoritative there. Keep the provider-neutral conformance runner, generated MCP bridge and deterministic Profile B stub where existing consumers use them. OKAI carries a byte-for-byte Apache-2.0 schema snapshot for isolated tests only. |
| `platform/ai/platform-diagnostics/consumer/openclaw` and `verify-openclaw-mcp-consumer.yaml` | Platform reference consumer against the normative contract. No OpenClaw dependency in OKAI installation. |
| `platform/ai/assistant` | Separate docs-assistant experiment. Includes indexing and MCP, answer-integrity verification, kagent configuration, public beta manifests and automation, fixtures and tests. Retain in Platform outside the WP01–WP07 runtime. |
| `platform/ai/openclaw`, `platform/ai/open-webui`, `build-openclaw-kubectl.yaml`, `platform/ai/assets` | Separate experiment/provider UI infrastructure, packaging and branding. Retain. |
| Platform docs, ADRs, website AI and localized research/capability pages | Platform authority and product references remain in place. |
| `platform/console/observed-state-producer`, `verify-console-observed-state-producer.yaml`, `publish-console-observed-state-producer.yaml` | Platform. Generic collection, read RBAC, enrollment, Cluster API, VM/hosting projections and tests. OKAI consumes the existing mTLS observation protocol and scoped diagnostic fields. |
| Shared Keycloak, enrollment Gateway, PKI, Cilium and secret-store plumbing | Platform/UAM. OKAI owns the sanitized diagnostics-specific client input and trust bindings. No new issuer, collector, Gateway or secret store. |
| `verify-platform-diagnostics.yaml`, `publish-platform-diagnostics-facade.yaml` | Platform verification remains for retained contracts/profiles. OKAI stages the signed facade publisher, with the existing package and workflow policy. Before cutover, grant the approved publisher package write access and retire the former publisher in dependency order. |
| Console and OK Fleet | Client ownership remains unchanged. Console issues the server-side technical caller token and owns UAM/session/result presentation. OK Fleet owns native OIDC, target selection and presentation. Both consume ADR-021. |
| Pinned upstream HolmesGPT and protected Core | HolmesGPT uses the intact 0.50.0 chart/image. The OKAI image includes only the invoking/verification glue. The private Core pair is provisioned out of band from the authorized artifact owner and verified against `facade/core.sha256`. |

The contract snapshot SHA-256 is `a8cff55430159bf54ef399566f8af821eaa295115134205af01c25fb01b026df`.
It came from `platform/ai/platform-diagnostics/contract/openapi.yaml` at the
Platform tree above. Changes to the contract start in Platform.
The imported source is Apache-2.0, as recorded by both repositories' license
files. The Holmes binaries are distributed by upstream. The private Core's
artifact terms and source custody remain with its owner.

The Platform implementation and its image workflow remain available throughout
qualification. After founder acceptance and publication, switch consumers to the
verified new digest, run Platform's provider-neutral contract checks against
that digest, then retire the duplicate Platform source and publication path in a
separate reviewed change.
