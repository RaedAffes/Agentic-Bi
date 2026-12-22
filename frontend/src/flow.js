const NODE_WIDTH = 196
const NODE_HEIGHT = 64
const NODE_GAP = 26
const MAX_COLUMNS = 5
const ROW_GAP = 72

const PIPELINE_PHASES = [
  {
    id: 'ingestion',
    label: 'Ingestion & qualité',
    direction: 'LR',
    align: 'right',
    stepIds: ['sas', 'A1_ingestion', 'H1', 'A2_qualite'],
  },
  {
    id: 'imputation',
    label: 'Imputation & modélisation',
    direction: 'RL',
    stepIds: ['A3_experiment', 'H2', 'A3_imputation', 'A4_gold_dax', 'H3'],
  },
  {
    id: 'analysis',
    label: 'Analyse & livraison',
    direction: 'LR',
    align: 'left',
    stepIds: ['A5_analyste', 'A6_auditeur', 'HM', 'export_powerbi', 'A7_powerbi'],
  },
]

function getPhaseGroups(steps) {
  const stepsById = new Map(steps.map((step) => [step.id, step]))
  const included = new Set()
  const groups = PIPELINE_PHASES.map((phase) => {
    const phaseSteps = phase.stepIds
      .map((id) => stepsById.get(id))
      .filter(Boolean)
    phaseSteps.forEach((step) => included.add(step.id))
    return { ...phase, steps: phaseSteps }
  }).filter((phase) => phase.steps.length > 0)

  const remaining = steps.filter((step) => !included.has(step.id))
  for (let index = 0; index < remaining.length; index += MAX_COLUMNS) {
    const phaseSteps = remaining.slice(index, index + MAX_COLUMNS)
    const phaseNumber = groups.length + 1
    groups.push({
      id: `other-${phaseNumber}`,
      label: `Autres étapes ${phaseNumber}`,
      direction: phaseNumber % 2 === 0 ? 'RL' : 'LR',
      align: 'left',
      steps: phaseSteps,
    })
  }
  return groups
}

export function buildFlowModel(steps) {
  if (!steps.length) return { nodes: [], edges: [] }

  const groups = getPhaseGroups(steps)
  const phases = new Map()
  const positions = new Map()
  const nodes = []

  groups.forEach((phase, phaseIndex) => {
    const rowTop = 24 + phaseIndex * (NODE_HEIGHT + ROW_GAP)
    const firstColumn = phase.align === 'right' ? MAX_COLUMNS - phase.steps.length : 0

    phase.steps.forEach((step, index) => {
      const column = phase.direction === 'LR'
        ? firstColumn + index
        : MAX_COLUMNS - 1 - index
      const stepNode = {
        id: step.id,
        type: 'pipeline',
        position: {
          x: 24 + column * (NODE_WIDTH + NODE_GAP),
          y: rowTop,
        },
        data: {
          ...step,
          sequence: steps.findIndex((item) => item.id === step.id) + 1,
          direction: phase.direction,
        },
        width: NODE_WIDTH,
        height: NODE_HEIGHT,
        zIndex: 1,
      }
      nodes.push(stepNode)
      phases.set(step.id, phase)
      positions.set(step.id, { phaseIndex, column })
    })
  })

  const edges = steps.slice(1).map((step, index) => {
    const previous = steps[index]
    const isActive = step.status === 'EN_COURS'
    const isFailed = ['ECHEC', 'REJETE'].includes(step.status)
    const isComplete = previous.status === 'TERMINE' && step.status === 'TERMINE'
    const isLinked = previous.status === 'TERMINE' && step.status !== 'INACTIF'
    const samePhase = phases.get(previous.id)?.id === phases.get(step.id)?.id
    const direction = phases.get(previous.id)?.direction
    const sourceHandle = samePhase
      ? direction === 'LR' ? 'right-source' : 'left-source'
      : 'bottom-source'
    const targetHandle = samePhase
      ? direction === 'LR' ? 'left-target' : 'right-target'
      : 'top-target'
    const previousPosition = positions.get(previous.id)
    const stepPosition = positions.get(step.id)
    const isNextLaneStart = !samePhase && previousPosition && stepPosition
      && stepPosition.phaseIndex === previousPosition.phaseIndex + 1

    return {
      id: `${previous.id}-${step.id}`,
      source: previous.id,
      target: step.id,
      sourceHandle,
      targetHandle,
      type: 'smoothstep',
      className: isActive ? 'edge-active' : isFailed ? 'edge-failed' : isComplete ? 'edge-completed' : isNextLaneStart ? 'edge-phase-transition' : '',
      animated: isActive,
      style: {
        stroke: isFailed ? '#ef4444' : isActive || isLinked ? '#22c55e' : '#73777f',
        strokeWidth: isActive || isComplete || isFailed || isNextLaneStart ? 2.2 : 1.7,
      },
    }
  })
  return { nodes, edges }
}
