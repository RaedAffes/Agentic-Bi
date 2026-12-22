export const STATUS_META = {
  INACTIF: { label: 'En attente', className: 'status-idle' },
  EN_COURS: { label: 'En cours', className: 'status-running' },
  TERMINE: { label: 'Terminé', className: 'status-success' },
  ECHEC: { label: 'Échec', className: 'status-failed' },
  REJETE: { label: 'Refusé', className: 'status-rejected' },
  EN_ATTENTE_VALIDATION: { label: 'À valider', className: 'status-waiting' },
}

const STARTUP_MESSAGES = new Set([
  'Run Databricks en cours de démarrage.',
  'Reprise après décision humaine.',
])

const NODE_WIDTH = 250
const NODE_HEIGHT = 94

export function isDatabricksPreparing(run) {
  if (run?.status !== 'EN_COURS' || !STARTUP_MESSAGES.has(run.message)) return false
  const steps = run.steps || []
  if (steps.some(({ status }) => ['TERMINE', 'ECHEC', 'REJETE', 'EN_ATTENTE_VALIDATION'].includes(status))) {
    return false
  }
  const activeSteps = steps.filter(({ status }) => status === 'EN_COURS')
  return activeSteps.length === 0 || (
    activeSteps.length === 1 && activeSteps[0].id === run.current_step
  )
}

export function normalizeRunProgress(run) {
  if (!isDatabricksPreparing(run)) return run
  return {
    ...run,
    current_step: null,
    steps: (run.steps || []).map((step) => (
      step.status === 'EN_COURS' ? { ...step, status: 'INACTIF' } : step
    )),
  }
}

export function chooseRestoredRun(runs, savedRunId) {
  return runs.find(({ run_id }) => run_id === savedRunId) || runs[0] || null
}

export function canRetryFailedStep(step) {
  return step?.status === 'ECHEC' && step.group !== 'Validation humaine'
}

export function mergeRunSteps(definitions, run) {
  const actualSteps = new Map((run?.steps || []).map((step) => [step.id, step]))
  return definitions.map((definition) => ({ ...definition, ...actualSteps.get(definition.id) }))
}

export function formatStepError(step, workflowError = '') {
  if (step.id === 'sas' && /Secret Scope Databricks|clé 'hmac-key'/.test(workflowError)) {
    return workflowError
  }
  if (/NotebookRun|NotebookExecutionException|com\.databricks\./.test(step.message || '')) {
    return 'Échec du notebook dans Databricks. Consultez le run ci-dessous pour le détail.'
  }
  return step.message || ''
}

export function buildFlowModel(steps) {
  const graph = new dagre.graphlib.Graph()
  graph.setDefaultEdgeLabel(() => ({}))
  graph.setGraph({ rankdir: 'LR', ranksep: 66, nodesep: 36, marginx: 40, marginy: 40 })
  steps.forEach((step) => graph.setNode(step.id, { width: NODE_WIDTH, height: NODE_HEIGHT }))
  steps.slice(1).forEach((step, index) => graph.setEdge(steps[index].id, step.id))
  dagre.layout(graph)

  const nodes = steps.map((step) => {
    const position = graph.node(step.id)
    return {
      id: step.id,
      type: 'pipeline',
      position: { x: position.x - NODE_WIDTH / 2, y: position.y - NODE_HEIGHT / 2 },
      data: step,
      width: NODE_WIDTH,
      height: NODE_HEIGHT,
    }
  })
  const edges = steps.slice(1).map((step, index) => {
    const previous = steps[index]
    const isActive = ['EN_COURS', 'EN_ATTENTE_VALIDATION'].includes(step.status)
    return {
      id: `${previous.id}-${step.id}`,
      source: previous.id,
      target: step.id,
      type: 'smoothstep',
      animated: isActive,
      style: { stroke: isActive ? '#0969da' : '#afb8c1', strokeWidth: 1.5 },
    }
  })
  return { nodes, edges }
}
