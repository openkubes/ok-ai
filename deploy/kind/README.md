# Clean-room Kind acceptance

Use the approved Platform checkout, the OKAI candidate checkout and a new protected lab directory.
The scripts assume dedicated Docker Desktop Kind clusters called `okai-wp08-a` and
`okai-wp08-b`. Check that these names are unused and that Docker's current context
is the approved local one. The installed model defaults remain dark.

```sh
umask 077
kind create cluster --config deploy/kind/cluster.yaml --name okai-wp08-a --kubeconfig "$LAB/a.kubeconfig"
kind create cluster --config deploy/kind/cluster.yaml --name okai-wp08-b --kubeconfig "$LAB/b.kubeconfig"
for side in a b; do
  helm --kubeconfig "$LAB/$side.kubeconfig" --kube-context "kind-okai-wp08-$side" upgrade --install cilium \
    oci://quay.io/cilium/charts/cilium --version 1.18.6 -n kube-system -f deploy/kind/cilium.yaml
  kubectl --kubeconfig "$LAB/$side.kubeconfig" --context "kind-okai-wp08-$side" \
    -n kube-system rollout status ds/cilium --timeout=10m
done
```

Obtain the B node's private Kind bridge address from Docker inspection. Use the
qualified client profiles for this lab, with `okai-wp08-a` and `okai-wp08-b`
as the target cluster IDs and `okai-diagnostics-synthetic/wp01-healthy` as the
Deployment. Keep Console's accepted BFF configuration and the native Keycloak
profile separate. Choose per-client grants intentionally and include a target
each caller is denied. Create the scoped test resources and certificates.

```sh
python3 deploy/kind/prepare.py "$LAB" "$B_NODE_IP" "$NATIVE_PROFILE" "$CONSOLE_PROFILE"
producer="$PLATFORM/platform/console/observed-state-producer"
image=okai-wp08-producer:local
docker build -f "$producer/Containerfile" -t "$image" "$producer"
for side in a b; do
  cluster="okai-wp08-$side"
  kind load docker-image --name "$cluster" "$image"
  loaded="docker.io/library/$image"
  digest=$(docker exec "$cluster-control-plane" ctr -n k8s.io images ls |
    awk -v ref="$loaded" '$1 == ref { print $3 }')
  test -n "$digest"
  immutable="docker.io/library/okai-wp08-producer@$digest"
  docker exec "$cluster-control-plane" ctr -n k8s.io images tag "$loaded" "$immutable"
  helm --kubeconfig "$LAB/$side.kubeconfig" --kube-context "kind-$cluster" upgrade --install okai-producer \
    "$producer/chart" -n okai-diagnostics-synthetic -f deploy/kind/producer-values.yaml \
    -f "$LAB/producer-$side-site.yaml" --set "clusterName=$cluster" --set "image=$immutable" --wait
done
```

The A Producer allows ingress from the facade pod selector in
`okai-diagnostics-eval`. The B Producer allows only the A node's private
bridge IP; the fixture expects a local-only NodePort 30443 forwarding to B's
existing Producer port 8443. The B NodePort must stay off host interfaces.
Install `producer-b-nodeport.yaml` on B with the explicitly selected B kubeconfig.
The facade grants egress only to the A Producer service and B bridge address.
This route is for disposable Kind only. The site paths use the existing private
routing and trust boundaries documented in [Install OKAI](../../docs/INSTALL.md).

Build and load the facade into A, then follow the installation guide with
`localImage: true`, `image: okai-facade:local` and two Producer identity
entries. The script provisions `okai-facade-producer-a` and
`okai-facade-producer-b` Secrets. Confirm both Producers report different
cluster UIDs and the same workload name. A should be ready and B should report
`CrashLoopBackOff` and prior exit code 42. Run the TLS and dark admission
checks before connecting clients or considering any release.

### Final client checks

- Reuse the accepted local Console and OK2 runtimes, updating only local config
  to point at the packaged service. For native OK2 use loopback 58427 to reach
  facade 8081 and the qualified local Keycloak route at 58425. For the Console
  BFF forward a separate loopback port to facade 8080. Verify both private CA
  paths and render matching execution timeouts.
- Check authenticated requests on both listeners, cross-listener and cross-cluster
  denial, and 60-second token rotation within the same OK2 session. After a
  separate model release, confirm the healthy and crashing findings, provenance,
  abstention, expiry and cancellation. Record the client and backend revisions,
  invocation receipts, and actual test outcomes.
- Close the grant and fence provider egress before ending the test. Leave
  the accepted WP01–WP07 runtime and its cluster contexts alone.
