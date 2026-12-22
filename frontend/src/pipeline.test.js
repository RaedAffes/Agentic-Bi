import assert from 'node:assert/strict'
import test from 'node:test'
import {
  canRetryFailedStep,
  chooseRestoredRun,
  formatStepError,
  isDatabricksPreparing,
  mergeRunSteps,
  normalizeRunProgress,
} from './pipeline.js'
import { buildFlowModel } from './flow.js'

test('merges live run statuses into the API step definitions', () => {
  const definitions = [
    { id: 'A1', label: 'Ingestion', group: 'Agent' },
    { id: 'H1', label: 'Validation', group: 'Validation humaine' },
  ]
  const run = {
    steps: [
      { id: 'A1', status: 'TERMINE' },
      { id: 'H1', status: 'EN_ATTENTE_VALIDATION', validator: null },
    ],
  }

  assert.deepEqual(mergeRunSteps(definitions, run).map(({ status }) => status), ['TERMINE', 'EN_ATTENTE_VALIDATION'])
})

test('restores the previously active run when the dashboard is reopened', () => {
  const runs = [{ run_id: 'newest' }, { run_id: 'active' }]

  assert.equal(chooseRestoredRun(runs, 'active').run_id, 'active')
  assert.equal(chooseRestoredRun(runs, 'missing').run_id, 'newest')
  assert.equal(chooseRestoredRun([], 'missing'), null)
})

test('shows the SAS preflight diagnosis instead of the stale Databricks stack trace', () => {
  const failure = {
    id: 'sas',
    message: 'An error occurred while calling NotebookRun. com.databricks.NotebookExecutionException',
  }
  const preflightError = "Le Secret Scope Databricks 'agentic-bi' est absent. Créez-le avec la clé 'hmac-key' avant de lancer le pipeline."

  assert.equal(formatStepError(failure, preflightError), preflightError)
})

test('replaces Databricks stack traces with a concise message', () => {
  assert.equal(
    formatStepError({ id: 'sas', message: 'com.databricks.NotebookExecutionException: FAILED at com.databricks.WorkflowDriver.run' }),
    'Échec du notebook dans Databricks. Consultez le run ci-dessous pour le détail.',
  )
})

test('preserves useful non-Databricks step errors', () => {
  assert.equal(formatStepError({ id: 'A1_ingestion', message: 'Fichier source manquant.' }), 'Fichier source manquant.')
})

test('does not mark the first agent active while Databricks is still preparing', () => {
  const run = {
    status: 'EN_COURS',
    current_step: 'sas',
    message: 'Run Databricks en cours de démarrage.',
    steps: [
      { id: 'sas', status: 'EN_COURS' },
      { id: 'A1_ingestion', status: 'INACTIF' },
    ],
  }

  const normalized = normalizeRunProgress(run)

  assert.equal(isDatabricksPreparing(normalized), true)
  assert.equal(normalized.current_step, null)
  assert.deepEqual(normalized.steps.map(({ status }) => status), ['INACTIF', 'INACTIF'])
})

test('preserves real pipeline progress after Databricks preparation finishes', () => {
  const run = {
    status: 'EN_COURS',
    current_step: 'sas',
    message: '',
    steps: [{ id: 'sas', status: 'EN_COURS' }],
  }

  assert.equal(normalizeRunProgress(run), run)
  assert.equal(isDatabricksPreparing(run), false)
})

test('offers a retry only for a failed worker step, never a human gate', () => {
  assert.equal(canRetryFailedStep({ status: 'ECHEC', group: 'Agent · Silver' }), true)
  assert.equal(canRetryFailedStep({ status: 'EN_COURS', group: 'Agent · Silver' }), false)
  assert.equal(canRetryFailedStep({ status: 'ECHEC', group: 'Validation humaine' }), false)
})

test('builds a sequential graph from actual step order without sample nodes', () => {
  const steps = [{ id: 'sas', status: 'TERMINE' }, { id: 'A1_ingestion', status: 'EN_COURS' }, { id: 'H1', status: 'INACTIF' }]

  const { nodes, edges } = buildFlowModel(steps)

  assert.deepEqual(nodes.filter(({ type }) => type === 'pipeline').map(({ id }) => id), ['sas', 'A1_ingestion', 'H1'])
  assert.deepEqual(edges.map(({ source, target }) => [source, target]), [['sas', 'A1_ingestion'], ['A1_ingestion', 'H1']])
  assert.equal(edges[0].animated, true)
  assert.equal(edges[0].style.stroke, '#22c55e')
  assert.equal(edges[1].animated, false)
})

test('marks a failed pipeline link red without animating it', () => {
  const steps = [{ id: 'sas', status: 'TERMINE' }, { id: 'A1_ingestion', status: 'ECHEC' }]

  const { edges } = buildFlowModel(steps)

  assert.equal(edges[0].animated, false)
  assert.equal(edges[0].style.stroke, '#ef4444')
})

test('keeps the transfer animation stopped while a human gate awaits validation', () => {
  const steps = [
    { id: 'A1_ingestion', status: 'TERMINE' },
    { id: 'H1', status: 'EN_ATTENTE_VALIDATION' },
    { id: 'A2_qualite', status: 'INACTIF' },
  ]

  const { edges } = buildFlowModel(steps)

  assert.equal(edges[0].animated, false)
  assert.equal(edges[0].style.stroke, '#22c55e')
  assert.equal(edges[1].animated, false)
  assert.equal(edges[1].style.stroke, '#73777f')
})

test('lays out the full fourteen-step workflow as connected boxes without phase cards', () => {
  const ids = [
    'sas', 'A1_ingestion', 'H1', 'A2_qualite',
    'A3_experiment', 'H2', 'A3_imputation', 'A4_gold_dax', 'H3',
    'A5_analyste', 'A6_auditeur', 'HM', 'export_powerbi', 'A7_powerbi',
  ]
  const steps = ids.map((id) => ({ id, status: 'INACTIF' }))

  const { nodes, edges } = buildFlowModel(steps)
  const stageNodes = nodes.filter(({ type }) => type === 'pipeline')
  const phaseNodes = nodes.filter(({ type }) => type === 'phase')

  assert.equal(stageNodes.length, 14)
  assert.equal(phaseNodes.length, 0)
  assert.equal(edges.length, 13)
  assert.equal(edges[3].sourceHandle, 'bottom-source')
  assert.equal(edges[3].targetHandle, 'top-target')
  assert.equal(edges[8].sourceHandle, 'bottom-source')
  assert.equal(edges[8].targetHandle, 'top-target')
  assert.equal(stageNodes.find(({ id }) => id === 'A2_qualite').position.x, stageNodes.find(({ id }) => id === 'A3_experiment').position.x)
  assert.equal(stageNodes.find(({ id }) => id === 'H3').position.x, stageNodes.find(({ id }) => id === 'A5_analyste').position.x)
})
