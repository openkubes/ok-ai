# WP15 · One recorded follow-up

This local development slice takes one explicitly selected, authorized
WP14 historical workload investigation. Ask “What evidence suggests it
recovered?” The answer describes the earlier image-pull observation and
Event alongside the later ready snapshot. Both points have timestamps.
Continuous coverage is unavailable. The diagnosis still abstains, and
current health is unknown. A question about cause, current state, another
target or remediation abstains without citations.

The roles are relative to two explicit claims. Supporting references
establish an earlier image-pull fault. The counter reference weighs
against persistence at the later capture. WP14's synthetic
`recorded_history.state_observation` requires an ImagePullBackOff
observation with a replica deficit for the first fact and the requested
ready count with a running container for the second. The verifier binds
the Event to the earlier Pod in the enrolled namespace. The projection
checks all three fact flags as well as the Core verdict.

## Authority and data flow

1. The local harness runs one authenticated ADR-021 1.1.0 request over
   ASGI. Its request-local verifier retains the pinned Core verdict with
   the capture and invocation ID. Use that proof only after successful
   final publication. No parsing of symptom text or independent collection.
2. The trusted caller selects one result and supplies its server-owned
   binding, policy callback and absolute session and result deadlines
   translated to the same monotonic clock. The opaque Conversation
   instance is single-use. The caller must keep one instance per handle.
   Only question text comes from the user. The technical diagnostics
   identity and the human OIDC owner have separate responsibilities.
3. The authority must require a current session, scope, result, target
   enrollment including UIDs, and access to every requested reference.
   A missing decision denies access. Admission, answer publication,
   answer reads and individual citations all recheck. The host calls
   close on logout, cancellation or withdrawal. A denial observed for
   the bound owner retires the handle. A foreign reader cannot use it.
   Always use read or citation on subsequent access. Withdrawal cannot
   retract an already delivered answer. Never serve a cached copy.
4. Only the normalized reference metadata and times survive projection.
   Ambiguity or insufficient support yields abstention. An authorization
   failure returns no answer. A conversation expires within five minutes
   or earlier at either upstream deadline. One turn has four seconds.

The deterministic intent stand-in accepts a few English phrasings for
the same historical explanation. The answer is rendered solely from
verified roles. This is a local seam for a later bounded model proposal.
There is no model dispatch, agent, tool execution, persistence or new API.
The development directory is outside the facade image and mounted CI
test directory. Run these tests explicitly from the repository root with
the existing facade dependencies, Python 3.12 and Node 24.

```sh
export WP02_CORE=/absolute/path/to/core/verify.mjs
export WP02_NODE=/absolute/path/to/node
root="$PWD"
(cd "$(dirname "$WP02_CORE")" && shasum -c "$root/facade/core.sha256") &&
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=facade:facade/tests \
  python -m unittest discover -s facade/development -v
```

This qualifies an in-process synthetic authority. Before Console use,
New Console and UAM must independently qualify current target authorization
on both stored result and citation GETs, including withdrawal during
an otherwise valid session. Production would also need authoritative
expiry and withdrawal notification, trusted proof retention and a bounded
handle lifecycle across requests. No Console or live model exposure is
approved by this slice.
