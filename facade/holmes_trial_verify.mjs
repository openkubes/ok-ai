// Use the pinned Console Reasoning Core without exporting its private source.
import { pathToFileURL } from 'node:url'

const { verifyInvestigation } = await import(pathToFileURL(process.argv[2]))
const chunks = []
for await (const chunk of process.stdin) chunks.push(chunk)
const { target, evidence, decision, source } = JSON.parse(Buffer.concat(chunks).toString('utf8'))
const historical = source === 'wp14-recorded-synthetic-history'
if (!historical && !["wp02-recorded-fixture", "wp04b-live-synthetic"].includes(source)) process.exit(2)
const base = [target.cluster, target.namespace, target.workload].map(encodeURIComponent)
const expected = `k8s://${base[0]}/namespaces/${base[1]}/workloads/${base[2]}/`
const byField = new Map()
const uid = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/
function boundEvent(item) {
  const binding = item.data.event_provenance
  if (binding === undefined) return true
  return (historical || source === 'wp04b-live-synthetic') && item.type === 'event-observation'
    && item.data.registry_connection_refused === true
    && binding && binding.cluster === target.cluster && binding.namespace === target.namespace
    && binding.deployment === target.workload
    && ['cluster_uid', 'deployment_uid', 'involved_object_uid', 'event_uid']
      .every((field) => typeof binding[field] === 'string' && uid.test(binding[field]))
    && binding.capture_time === item.collectedAt
    && Number.isFinite(Date.parse(binding.event_time))
    && Date.parse(binding.event_time) <= Date.parse(binding.capture_time)
    && Number.isFinite(Date.parse(binding.snapshot_time))
    && Date.parse(binding.snapshot_time) <= Date.parse(binding.capture_time)
}

function boundLog(item) {
  const binding = item.data.log_provenance
  if (binding === undefined) return item.type !== 'log-observation'
  return source === 'wp04b-live-synthetic' && item.type === 'log-observation'
    && item.data.synthetic_startup_blocked === true && binding
    && binding.cluster === target.cluster && binding.namespace === target.namespace
    && binding.deployment === target.workload
    && ['cluster_uid', 'deployment_uid', 'pod_uid', 'pod', 'container']
      .every((field) => typeof binding[field] === 'string' && uid.test(binding[field]))
    && typeof binding.container_id === 'string' && /^(containerd|docker|cri-o):\/\/[a-f0-9]{64}$/.test(binding.container_id)
    && binding.sample_end === item.collectedAt
    && Date.parse(binding.container_started_at) <= Date.parse(binding.marker_at)
    && Date.parse(binding.sample_start) <= Date.parse(binding.marker_at)
    && Date.parse(binding.marker_at) <= Date.parse(binding.sample_end)
}

function boundHistory(item) {
  const phase = item.type === 'recorded-fault-state' ? 'fault' : item.type === 'recorded-recovery-state' ? 'recovery' : undefined
  const binding = item.data.history_provenance
  if (!historical) return phase === undefined && binding === undefined
  if (item.type === 'event-observation') return binding === undefined && item.data.event_provenance !== undefined
  return !!phase && binding && typeof item.data[`recorded_${phase}`] === 'boolean'
    && binding.cluster === target.cluster && binding.namespace === target.namespace && binding.deployment === target.workload
    && ['cluster_uid', 'namespace_uid', 'deployment_uid', 'pod_uid', 'replica_set_uid']
      .every((field) => typeof binding[field] === 'string' && uid.test(binding[field]))
    && binding.captured_at === item.collectedAt && Number.isFinite(Date.parse(item.collectedAt))
}

for (const item of evidence) {
  for (const field of Object.keys(item.data)) {
    if (field === "history_provenance") continue
    if (byField.has(field)) process.exit(2)
    byField.set(field, item.id)
  }
}
const recordedRule = {
  supporting: [['recorded_fault', true], ['registry_connection_refused', true]],
  counter: [['recorded_recovery', true]],
}
const gates = {
  healthy: {
    supporting: [['window_covered', true], ['ready_replicas', null], ['waiting_reason', 'Running']],
    counter: [['restart_count', 1, 'gte']],
  },
  crash_loop: {
    supporting: [['window_covered', true], ['waiting_reason', 'CrashLoopBackOff'], ['exit_code', 42], ['restart_count', 1, 'gte']],
    counter: [['ready_replicas', 1, 'gte']],
  },
  image_pull: {
    supporting: [['window_covered', true], ['waiting_reason', 'ImagePullBackOff'], ['registry_connection_refused', true]],
    counter: [['ready_replicas', 1, 'gte']],
  },
  startup_gate: {
    supporting: [['window_covered', true], ['waiting_reason', 'Running'], ['synthetic_startup_blocked', true]],
    counter: [['ready_replicas', 1, 'gte']],
  },
  selector_mismatch: {
    supporting: source === 'wp04b-live-synthetic' ? [['window_covered', true], ['endpoints', 0]]
      : [['window_covered', true], ['matching_pods', 0], ['endpoints', 0]],
    counter: [['endpoints', 1, 'gte']],
  },
}
const rules = historical ? (decision === 'recorded_history' ? recordedRule : null)
  : (Object.hasOwn(gates, decision) ? gates[decision] : null)
const ids = (terms) => [...new Set(terms.map(([field]) => byField.get(field)).filter(Boolean))]
const verify = (terms) => verifyInvestigation({
  target,
  evidence,
  analysis: {
    hypotheses: [{
      id: 'candidate', statement: 'WP02 typed observation checks', evidenceRefs: ids(terms),
      claims: terms.map(([field, value, op = 'equals'], index) => ({
        id: `fact-${index}`, statement: field, factRef: `${byField.get(field) ?? 'missing'}#/${field}`,
        assertion: { kind: 'fixtureObservation', op, value },
      })),
    }],
    recommendations: [],
  },
}, { bindEvidenceTarget: (_, item) => item.source === source && item.uri === expected + item.type && boundEvent(item) && boundLog(item) && boundHistory(item) })
const integrity = verify([])
if (integrity.verification.basis !== 'established') process.exit(2)
let result = null
if (rules) {
  const desired = evidence.find((item) => item.id === byField.get('desired_replicas'))?.data.desired_replicas
  const supporting = rules.supporting.map(([field, value, op]) => [field, value ?? desired, op])
  const completed = decision !== 'healthy' || (Number.isInteger(desired) && desired > 0)
  const support = verify(supporting).hypotheses[0].claims
  const counter = verify(rules.counter).hypotheses[0].claims
  if (completed && support.every(({ status }) => status === 'supported')
    && counter.every(({ status }) => status === 'supported' || status === 'contradicted')) {
    const supportIds = ids(supporting)
    const counterIds = ids(rules.counter.filter((_, index) => counter[index].status === 'supported'))
    const typedEvent = decision === 'image_pull' ? evidence.find((item) => item.data.event_provenance) : null
    const typedLog = decision === 'startup_gate' ? evidence.find((item) => item.data.log_provenance) : null
    if ((decision !== 'startup_gate' || (typedLog && supportIds.includes(typedLog.id)))
        && (!typedEvent || supportIds.includes(typedEvent.id))) {
      if (historical) {
        const earlier = evidence.find((item) => item.type === 'recorded-fault-state')
        const later = evidence.find((item) => item.type === 'recorded-recovery-state')
        const event = evidence.find((item) => item.type === 'event-observation')
        const before = earlier?.data.history_provenance
        const after = later?.data.history_provenance
        const binding = event?.data.event_provenance
        if (evidence.length === 3 && before && after && binding && counterIds.length === 1
            && ['cluster_uid', 'namespace_uid', 'deployment_uid'].every((field) => before[field] === after[field])
            && ['cluster_uid', 'deployment_uid'].every((field) => before[field] === binding[field])
            && before.pod_uid === binding.involved_object_uid && earlier.collectedAt === event.collectedAt
            && Date.parse(earlier.collectedAt) < Date.parse(later.collectedAt)) {
          result = ['abstain', supportIds, counterIds]
        }
      } else if ((typedEvent || typedLog) && counterIds.length) result = ['abstain', supportIds, counterIds]
      else if (!counterIds.some((id) => supportIds.includes(id))) result = [decision, supportIds, counterIds]
    }
  }
}
process.stdout.write(JSON.stringify(result))
