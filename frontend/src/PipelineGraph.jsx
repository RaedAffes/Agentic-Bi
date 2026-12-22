import { useMemo } from 'react'
import { Handle, MarkerType, Position, ReactFlow } from '@xyflow/react'
import '@xyflow/react/dist/style.css'
import { Check, CircleAlert, CircleHelp, Clock3, LoaderCircle } from 'lucide-react'
import { buildFlowModel } from './flow.js'
import { STATUS_META } from './pipeline.js'

function StatusMark({ status }) {
  if (status === 'EN_COURS') return <LoaderCircle className="spin" size={13} aria-hidden="true" />
  if (status === 'TERMINE') return <Check size={13} aria-hidden="true" />
  if (status === 'ECHEC' || status === 'REJETE') return <CircleAlert size={13} aria-hidden="true" />
  if (status === 'EN_ATTENTE_VALIDATION') return <Clock3 size={13} aria-hidden="true" />
  if (status === 'INACTIF') return null
  return <CircleHelp size={13} aria-hidden="true" />
}

function PipelineNode({ data, selected }) {
  const meta = STATUS_META[data.status] || STATUS_META.INACTIF
  const waiting = data.status === 'EN_ATTENTE_VALIDATION'
  return (
    <article
      className={`flow-node ${meta.className} ${waiting ? 'is-awaiting' : ''} ${selected ? 'is-selected' : ''}`}
      aria-label={`${data.label}, ${meta.label}`}
      title={`${data.label} · ${meta.label}`}
    >
      <Handle id="top-target" type="target" position={Position.Top} />
      <Handle id="bottom-source" type="source" position={Position.Bottom} />
      <Handle id="left-target" type="target" position={Position.Left} />
      <Handle id="left-source" type="source" position={Position.Left} />
      <Handle id="right-target" type="target" position={Position.Right} />
      <Handle id="right-source" type="source" position={Position.Right} />
      <div className="flow-node-main">
        <div className="flow-node-text">
          <strong title={data.label}>{data.label}</strong>
        </div>
        {data.status !== 'INACTIF' && (
          <span className={`flow-node-status ${meta.className}`} aria-hidden="true">
            <StatusMark status={data.status} />
          </span>
        )}
      </div>
    </article>
  )
}

const nodeTypes = { pipeline: PipelineNode }

export default function PipelineGraph({ steps, selectedId, onSelect }) {
  const { nodes, edges } = useMemo(() => buildFlowModel(steps), [steps])
  if (!steps.length) {
    return <div className="flow-empty" role="status" aria-label="Aucune étape disponible" />
  }
  return (
    <div className="flow-canvas">
      <ReactFlow
        nodes={nodes.map((node) => ({ ...node, selected: node.id === selectedId }))}
        edges={edges.map((edge) => ({
          ...edge,
          markerEnd: { type: MarkerType.ArrowClosed, color: edge.style.stroke },
        }))}
        nodeTypes={nodeTypes}
        onNodeClick={(_, node) => {
          if (node.type === 'pipeline') onSelect(node.id)
        }}
        fitView
        fitViewOptions={{ padding: 0.18, minZoom: 0.25, maxZoom: 0.92 }}
        minZoom={0.2}
        maxZoom={1.3}
        nodesDraggable={false}
        nodesConnectable={false}
        elementsSelectable
        aria-label="Graphe du pipeline BI"
      />
    </div>
  )
}
