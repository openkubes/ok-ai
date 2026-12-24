# Install OKAI

This installs the evaluation-only ADR-021 facade and upstream HolmesGPT.
Start with model credentials detached and no model grant. All commands below
use an explicitly selected kubeconfig and context. Installation uses the
files in this checkout and the approved external inputs below.

## Inputs and ownership

| Input | Provisioning and verification |
| --- | --- |
| Kubernetes, private connectivity and enforcing NetworkPolicy | Use existing Platform inventory and routing. Establish private DNS, an enforced default deny and a narrowly scoped path from each caller to its listener and from the facade to each enrolled Producer. The Kind fixture uses the pinned Cilium 1.18.6 chart (OCI digest `sha256:e6af2ea4c95ed5e439152814927c83ccce7188d49a7815f6a1f5181804e89a20`). |
| HolmesGPT | `deploy/bin/fetch-holmes` checks the upstream chart archive. `deploy/holmes/values.yaml` pins the multi-platform manifest containing the previously qualified AMD64 child and the upstream ARM64 child. The service is private, with API auth and TLS. RBAC, operator, tools, remediation and telemetry are disabled. |
| Facade OCI | Use a full verified SHA-256 digest for installation. Build locally with `docker build --build-arg VCS_REF="$(git rev-parse HEAD)" -t okai-facade:local facade`. Only the disposable Kind profile sets `localImage: true`, with the image preloaded. |
| Reasoning Core | The artifact owner delivers `verify.mjs` and `canonical.mjs` from protected revision `3e0992a813958c82a572a80f4bd46ff3dfc353b8`. `deploy/bin/provision-core` verifies both files and submits them to the native Secret API from protected local files. The process verifies the mounted bytes again before opening sockets and executes only its private snapshot of the verified bytes. |
| Producer connections | Install the Platform chart 0.6.0 with the reviewed WP06 code or a subsequently qualified signed image. Configure exact Deployment and Service names, appropriate tenant ownership, and a dedicated mTLS client identity for each source. A remote source must expose the existing Producer HTTPS contract privately to the facade or via the existing qualified connectivity path. Pin its `kube-system` UID and the current resource UIDs. Re-enrollment after a rebuild requires new UID bindings. |
| Native OK2 identity | Reuse the existing Keycloak realm and `deploy/keycloak-ok2-client.json`. Compare the sanitized import against the existing client using approved IAM tooling before creating it. Require PKCE S256, the exact loopback callback, 60-second `at+jwt` access tokens, the `openkubes-diagnostics` audience and a realm session with at least 60 minutes of interactive use. No offline tokens. Publish only the realm's approved public signing keys in the auth profile. |
| Console technical identity | Use the existing Console BFF WP04b config and signer under UAM. Pin its HTTPS issuer `<console-origin>/okai/wp04b`, audience `okai-wp04b`, subject `console-wp04b`, and the BFF's public key in a different auth profile. The private key stays in Console. |
| Private trust and credentials | Existing protected secret provisioning supplies `okai-facade-serving-tls` and `okai-holmes-serving-tls` (each with `tls.crt` and `tls.key`), `okai-holmes-api-auth` (key `apiKey`), and each dedicated Producer client Secret (`ca.crt`, `tls.crt`, `tls.key`). Use the site CA and a Holmes serving SAN of `okai-holmes.okai-diagnostics-eval.svc.cluster.local`; publish only the public CA in `okai-holmes-ca` under `ca.crt`. Issue the facade certificate for the exact Console private service and native route names used by clients. Never export Secret data into the bundle. |

## Ordered procedure

1. Reconcile prerequisites, enroll the Producers from Platform, and verify
   freshness, source identity and mTLS with a scoped client. Set the client trust
   to the Producer's issuing CA. For received/forwarded observations, qualify
   compatibility with the same mTLS HTTPS snapshot before enrolling that source.
2. Apply the dedicated namespace, no-API Holmes service account and network
   policies. Complete the protected inputs above before starting pods.

   ```sh
   kubectl --kubeconfig "$KUBECONFIG" --context "$CONTEXT" apply -f deploy/bootstrap.yaml
   deploy/bin/provision-core "$KUBECONFIG" "$CONTEXT" "$CORE_DIRECTORY"
   deploy/bin/fetch-holmes "$DOWNLOAD_DIRECTORY"
   ```

3. Prepare the public facade profiles and registry as files. All required
   values derive from the approved installation, current workload inventory and
   the two public issuer key sets. Keep these profiles under environment access
   control, since they contain subject and topology identifiers.

   **Both** `native.json` and `console.json` have `issuer`, `audience`,
   `cluster` (installation identifier), `jwks: {"keys": [...]}`,
   `max_token_lifetime_seconds: 60`, `grants: {}`, and
   `investigation_targets: {"subject": [{"cluster":"cluster-a","namespace":"workloads","workload":"name"}]}`.
   Native targets must be Deployments. Console receives the existing Deployment
   and Service diagnostics flow. Authorization is explicit per subject and
   target. The two profiles cannot share subjects or issuers.

   `registry.json` has `sources` (a map from each cluster name to
   `{"origin":"https://private-producer:8443","cluster_uid":"current-kube-system-uid"}`)
   and `resources` (an array of objects with `cluster`, `namespace`, `workload`,
   `kind` and `uid`). Bind the identity name in Helm to the identical source name.
   Set `clientPeers`, `nativeClientPeers` and `producerEgress` to the approved
   narrow NetworkPolicy peers/ports. Specify IP or pod identities appropriate
   to the enforcing CNI and verify what it actually admits.

   ```sh
   kubectl --kubeconfig "$KUBECONFIG" --context "$CONTEXT" -n okai-diagnostics-eval \
     create configmap okai-facade-config --from-file=registry.json --from-file=native.json --from-file=console.json
   helm --kubeconfig "$KUBECONFIG" --kube-context "$CONTEXT" upgrade --install okai \
     "$DOWNLOAD_DIRECTORY/holmes-0.50.0.tgz" -n okai-diagnostics-eval -f deploy/holmes/values.yaml --wait --timeout 5m
   helm --kubeconfig "$KUBECONFIG" --kube-context "$CONTEXT" upgrade --install okai-facade \
     deploy/facade -n okai-diagnostics-eval -f "$SITE_FACADE_VALUES" --wait --timeout 5m
   ```

4. Verify readiness, exact running digests, mounted Core pins, no API token in
   either OKAI pod, no model Secret exposure, and default-deny policies by
   testing allowed and denied connections. Check the serving SAN and approved
   CA at both facade route endpoints. Route Console to facade port 8080 and
   OK2 to 8081. The separate sockets select separate profiles from the verified
   listener, and share the same workload engine and release admission budget.
   The merged OK2 client currently pins the local HTTPS origins
   `https://localhost:58427` (diagnostics) and `https://localhost:58425/realms/diag`
   (issuer). Keep those exact routes for local acceptance. A different site
   origin requires a later reviewed client/config change.
5. Confirm unauthenticated, expired, wrong-listener and cross-cluster calls
   fail before collection. An authorized request with model release closed
   must return `403 model_release_closed`.
6. For a separately approved synthetic evaluation, use the protected Holmes
   model Secret and the reviewed `deploy/holmes/approved-model.network.yaml`
   policy allowing only the Anthropic HTTPS destination. For that window apply
   `deploy/holmes/approved-model.values.yaml` after the dark values to attach
   the protected Secret reference. Keep the Holmes bearer and Anthropic credential separate.
   Configure `releaseSecret` ahead of the run with the Secret absent. Create the
   grant after the facade starts, using the process epoch in `/tmp/okai-epoch`,
   allowed targets, model, protected approval reference, start/end timestamps and
   admission bound. `ModelRelease` checks the Secret key `release.json` before any model request and at
   result publication. If the file changes after the first admission, the
   process rejects it. A restart rotates the epoch and closes the old grant.
   Establish credential-free DNS/TLS connectivity before attaching the hosted
   key. At closure remove the grant and fence provider egress immediately. Secret projection is asynchronous, so confirm the grant is gone on the running instance or rotate the process epoch before declaring closure.
   Preserve the approved cancellation limitation below.

Use the same investigation timeout on all three endpoints/clients, default 300
seconds and maximum 3600. The facade authorizes at admission. Already admitted
requests may continue after logout or token expiry until completion or the
execution deadline. A held access token expires within 60 seconds of issuance.
Ending the issuer session prevents refresh. Clients suppress results after
cancellation or session loss. If a Holmes exchange is cancelled and runtime
termination cannot be confirmed, quarantine it and fail closed. Close the grant
and fence egress, terminate/recover the runtime, and require a new grant for the
fresh facade epoch. Anthropic-side compute cancellation remains unconfirmed.

## Release, upgrade, rollback and uninstall

After approval, the signed publisher requires a GitHub-verified annotated tag on
main, checks the exact image as non-root, gates vulnerabilities, publishes to
the existing GHCR package, attests provenance and SBOM, and signs the immutable
digest. Before the first publication verify the repository's existing tag
rules and restrict signed release tag creation to authorized maintainers. Verify expected workflow identity, provenance, SBOM, and architecture
before any install. Grant package access only through the existing protected
GitHub package process. No tag or publication is required for a Kind build.

```sh
cosign verify --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --certificate-identity "https://github.com/openkubes/ok-ai/.github/workflows/publish-diagnostics-facade.yaml@refs/tags/$RELEASE_TAG" "$IMAGE"
gh attestation verify "oci://$IMAGE" --repo openkubes/ok-ai \
  --signer-workflow openkubes/ok-ai/.github/workflows/publish-diagnostics-facade.yaml
gh attestation verify "oci://$IMAGE" --repo openkubes/ok-ai \
  --signer-workflow openkubes/ok-ai/.github/workflows/publish-diagnostics-facade.yaml \
  --predicate-type https://spdx.dev/Document
```

For upgrade, close the release grant and model egress, record Helm revisions and
running digests, then upgrade while dark and verify the same boundaries again.
Use `helm history` and `helm rollback <release> <revision> --wait` with the
selected kubeconfig and context. Roll back the facade before Holmes if both
change, reconcile the separately managed profiles and trust, and validate both
listener identities again. Never restore an old grant or reuse a previous
process epoch.

To uninstall, close the grant, fence egress, disconnect clients, uninstall the
facade and then Holmes. Confirm runtime termination before revoking/deleting
pilot credentials. Remove only dedicated OKAI references via their owners.
Keep shared Keycloak, CA, Producers, namespaces and policies under their
existing ownership unless their retirement is explicitly approved. The
disposable Kind fixture is separate from shared or permanent clusters.
