# WP15 · Local model-backed conversation

This development-only experiment uses one already admitted synthetic
WP14 investigation and allows two questions per handle. A local model
chooses a structured answer plan. OKAI independently checks every
reference against the request-local Core proof and constructs the
actual statements from typed observations. The model never supplies
display text. The output covers the earlier symptom and Event, the
later ready observation, the interval and the coverage gap. No cause
or current health is inferred.

## Example

A question about the time between observations can produce a 60-second
interval. A follow-up about the second reading can lead with readiness
at the later capture. The later observation weighs against persistence
at that instant. It cannot establish uninterrupted recovery.

## Local integration

- Keep the existing ADR-021 1.1.0 entry point and the pinned Reasoning
  Core. Compose LocalModelConversation with the same trusted binding,
  proof, result, authorization callback and deadlines as Slice 1. Use
  only the reserved synthetic result. Never use live credentials,
  operator text, unreviewed sources or real identities.
- Supply a dedicated loopback HolmesChat with the isolated test transport.
  The original diagnostic entry point still validates its own finding.
  The local path uses the shared bounded exchange, cancellation and
  quarantine behavior. The evaluation harness connects a network-disabled
  HolmesGPT 0.50.0 container to the pinned local Ollama gpt-oss:20b
  through standard I/O. No tool inventory, external fallback, agent worker
  or provider history store is required. The model receives only the
  synthetic question, typed refs and times, and the previous verified
  answer. Holmes rebuilds its system prompt, so the profile explicitly
  sets the additional prompt and disables generic tool reminders.
- A conservative English scope veto withholds obvious unsupported
  requests. It grants no access. Other questions require an actual
  inference. An invalid plan, missing support, counter-evidence omission,
  duplicate or foreign reference, or unrecognized scope yields abstention.
  Topic classification can be wrong. The claim vocabulary and
  independently verified citation set bound the impact of a wrong focus.
- Each turn has a 60-second budget within the original handle deadlines.
  Only the latest answer is readable. Session, tenant, result and target
  checks remain authoritative at admission, before dispatch, before
  publication and on every answer or citation read. On withdrawal the
  host must close the handle and discard cached presentation.
- Synthetic policy checks do not qualify real human sessions. Console
  exposure still requires current target checks on both stored GETs.
  This experiment has no new HTTP route, model grant or deployment.

## Tests

Use the pinned environment and explicit development test command in
[Slice 1](WP15-CONVERSATION.md). Transport doubles exercise malformed
answers, role checks and session lifecycle without starting any runtime.
The separate local inference receipt records actual model calls, prompt
hashes, timing and log checks. Its bounded replay harness is retained
with the qualification evidence. The development modules are outside
the shipped image and existing CI test mount.
