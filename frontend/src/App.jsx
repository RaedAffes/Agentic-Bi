import { Suspense, lazy, useCallback, useEffect, useMemo, useRef, useState } from 'react'
import {
  ArrowDownToLine,
  ArrowRight,
  Bot,
  Check,
  CircleAlert,
  CircleHelp,
  Clock3,
  BarChart3,
  ExternalLink,
  LoaderCircle,
  LogOut,
  MessageSquareText,
  PanelLeftClose,
  PanelLeftOpen,
  Play,
  RotateCcw,
  Send,
  SquarePen,
  Trash2,
  UserRound,
  Workflow,
  X,
} from 'lucide-react'
import {
  canRetryFailedStep,
  chooseRestoredRun,
  formatStepError,
  isDatabricksPreparing,
  mergeRunSteps,
  normalizeRunProgress,
  STATUS_META,
} from './pipeline.js'
import './App.css'

const PipelineGraph = lazy(() => import('./PipelineGraph.jsx'))
const ACTIVE_RUN_STORAGE_KEY = 'agentic-bi-active-run-id'

async function request(path, options = {}) {
  const response = await fetch(path, {
    headers: { 'Content-Type': 'application/json', ...(options.headers || {}) },
    ...options,
  })
  const body = await response.json().catch(() => ({}))
  if (!response.ok) throw new Error(body.detail || `Erreur HTTP ${response.status}`)
  return body
}

function updateHash(view) {
  const hash = view === 'landing' ? '#home' : `#${view}`
  window.history.replaceState(null, '', hash)
  window.scrollTo({ top: 0, behavior: 'smooth' })
}

function BotIcon({ size = 17 }) {
  return <Bot className="agent-icon" size={size} aria-hidden="true" />
}

function AgenticBILogo({ className = '', size = 'md' }) {
  const logoSizes = {
    sm: { height: 28, textClass: 'brand-logo-text-sm' },
    md: { height: 44, textClass: 'brand-logo-text-md' },
    lg: { height: 64, textClass: 'brand-logo-text-lg' },
  }
  const dimensions = logoSizes[size]

  return (
    <div className={`agentic-bi-logo ${className}`}>
      <svg
        height={dimensions.height}
        viewBox="0 0 100 100"
        fill="none"
        xmlns="http://www.w3.org/2000/svg"
        className="brand-logo-svg"
        aria-hidden="true"
      >
        <g transform="rotate(-45 50 50)">
          <path
            d="M12 50 C12 47 14 45 17 45 L83 45 C86 45 88 47 88 50 L88 83 C88 86 86 88 83 88 L17 88 C14 88 12 86 12 83 Z"
            fill="#006491"
          />
          <path
            d="M12 17 C12 14 14 12 17 12 L83 12 C86 12 88 14 88 17 L88 43 C88 46 86 48 83 48 L17 48 C14 48 12 46 12 43 Z"
            fill="#E31837"
          />
          <rect x="12" y="44" width="76" height="2" fill="#FFFFFF" opacity="0.95" />
          <circle cx="50" cy="30" r="7.5" fill="#FFFFFF" />
          <circle cx="34" cy="66" r="7.5" fill="#FFFFFF" />
          <circle cx="66" cy="66" r="7.5" fill="#FFFFFF" />
        </g>
      </svg>
      <span className={`brand-logo-text ${dimensions.textClass}`}>Agentic BI</span>
    </div>
  )
}

function Brand() {
  return (
    <a className="brand" href="#home">
      <AgenticBILogo size="md" />
    </a>
  )
}

function AnimatedBeamPreview() {
  const bots = [
    { x: 248, y: 104 },
    { x: 390, y: 48 },
    { x: 390, y: 104 },
    { x: 390, y: 160 },
    { x: 570, y: 80 },
    { x: 570, y: 128 },
  ]
  const reviews = [
    { x: 320, y: 104 },
    { x: 470, y: 48 },
    { x: 470, y: 104 },
    { x: 470, y: 160 },
    { x: 640, y: 80 },
    { x: 640, y: 128 },
  ]
  const routes = [
    'M 94 104 C 150 104, 190 104, 248 104',
    'M 248 104 C 275 104, 290 104, 320 104',
    'M 320 104 C 350 104, 360 48, 390 48',
    'M 320 104 C 350 104, 360 104, 390 104',
    'M 320 104 C 350 104, 360 160, 390 160',
    'M 390 48 C 425 48, 440 48, 470 48',
    'M 390 104 C 425 104, 440 104, 470 104',
    'M 390 160 C 425 160, 440 160, 470 160',
    'M 470 48 C 510 48, 530 80, 570 80',
    'M 470 104 C 510 104, 530 80, 570 80',
    'M 470 104 C 510 104, 530 128, 570 128',
    'M 470 160 C 510 160, 530 128, 570 128',
    'M 570 80 C 600 80, 610 80, 640 80',
    'M 570 128 C 600 128, 610 128, 640 128',
    'M 640 80 C 670 80, 675 104, 710 104',
    'M 640 128 C 670 128, 675 104, 710 104',
  ]

  return (
    <div className="beam-card" aria-label="Orchestrateur, agents IA, validations humaines et livrable Power BI">
      <div className="beam-card-heading">
        <h2>Human in the loop</h2>
      </div>
      <div className="beam-stage">
        <svg className="beam-lines" viewBox="0 0 760 208" preserveAspectRatio="none" aria-hidden="true">
          {routes.map((path, index) => <path className="beam-line" d={path} key={`line-${index}`} />)}
          {routes.map((path, index) => <path className="beam-flow" d={path} key={`flow-${index}`} />)}
        </svg>
        <div className="beam-node beam-human">
          <span className="beam-avatar"><UserRound size={20} /></span>
          <span>Orchestrateur</span>
        </div>
        {bots.map(({ x, y }, index) => (
          <div
            className="beam-node beam-agent"
            style={{ left: `${(x / 760) * 100}%`, top: `${(y / 208) * 100}%` }}
            key={`agent-${index}`}
            aria-label={`Agent IA ${index + 1}`}
          >
            <BotIcon size={18} />
          </div>
        ))}
        {reviews.map(({ x, y }, index) => (
          <div
            className="beam-node beam-review"
            style={{ left: `${(x / 760) * 100}%`, top: `${(y / 208) * 100}%` }}
            key={`review-${index}`}
            aria-label={`Validation humaine après l’agent IA ${index + 1}`}
          >
            <UserRound size={14} aria-hidden="true" />
          </div>
        ))}
        <div className="beam-node beam-output">
          <span className="beam-output-icon"><BarChart3 size={21} strokeWidth={2} /></span>
          <span>Power BI</span>
        </div>
      </div>
    </div>
  )
}

function Landing({ authenticated, loginMessage, loginBusy, onStart, onLogin, onLogout }) {
  return (
    <main className="landing-page">
      <header className="landing-nav">
        <Brand />
        <div className="landing-actions">
          {authenticated && <button className="button button-quiet" onClick={onLogin}>Tableau de bord</button>}
          {authenticated
            ? <button className="button button-quiet" onClick={onLogout}><LogOut size={14} /> Déconnexion</button>
            : <button className="button landing-login-button" onClick={onLogin} disabled={loginBusy}>{loginBusy ? 'Connexion…' : 'Connexion'}</button>}
        </div>
      </header>
      <section className="landing-hero">
        <div className="hero-copy">
          <h1>Automatisez votre workflow BI <em className="hero-highlight">avec l’IA.</em></h1>
          <button className="button button-primary hero-cta" onClick={onStart} disabled={loginBusy}>
            {authenticated ? 'Ouvrir le tableau de bord' : loginBusy ? 'Connexion en cours…' : 'Se connecter avec Databricks'}
          </button>
          {loginMessage && <p className="hero-auth-message" role="status">{loginMessage}</p>}
        </div>
        <AnimatedBeamPreview />
      </section>
    </main>
  )
}

function StatusMark({ status }) {
  if (status === 'EN_COURS') return <LoaderCircle className="spin" size={14} aria-hidden="true" />
  if (status === 'TERMINE') return <Check size={14} aria-hidden="true" />
  if (status === 'ECHEC' || status === 'REJETE') return <X size={14} aria-hidden="true" />
  if (status === 'EN_ATTENTE_VALIDATION') return <Clock3 size={14} aria-hidden="true" />
  return <CircleHelp size={13} aria-hidden="true" />
}

function Inspector({
  runId, databricksRunUrl, workflowError, databricksGateUrl, databricksGateUrlError,
  step, canRetryRun, onDecide, onRetryStep, retryBusy, gateBusy, gateError, onClose,
}) {
  if (!step) {
    return null
  }

  const meta = STATUS_META[step.status] || STATUS_META.INACTIF
  const canDecide = step.group === 'Validation humaine' && step.status === 'EN_ATTENTE_VALIDATION'
  const failureMessage = formatStepError(step, workflowError)
  return (
    <aside className="inspector">
      <div className="inspector-heading">
        <div>
          <span className="overline">{step.group}</span>
          <h2>{step.label}</h2>
        </div>
        <div className="inspector-heading-actions">
          <span className={`flow-status ${meta.className}`}><StatusMark status={step.status} />{meta.label}</span>
          <button className="icon-button" aria-label="Fermer les détails" onClick={onClose}><X size={15} /></button>
        </div>
      </div>
      <div className="inspector-body">
        {canDecide && (
          <section className="gate-action-card" aria-label="Validation humaine">
            {databricksGateUrl
              ? <a className="button button-quiet gate-view-button" href={databricksGateUrl} target="_blank" rel="noopener noreferrer">
                <ExternalLink size={14} /> Voir dans Databricks
              </a>
              : <span className="gate-link-missing">{databricksGateUrlError || 'Résultats Databricks indisponibles.'}</span>}
            <div className="gate-decision-actions">
              <button className="button button-primary" disabled={gateBusy} onClick={() => onDecide(step, 'APPROUVE')}>
                <Check size={14} /> Approuver
              </button>
              <button className="button button-quiet" disabled={gateBusy} onClick={() => onDecide(step, 'REFAIRE')}>
                <RotateCcw size={14} /> Refaire l’étape
              </button>
            </div>
            {gateError && <span className="inline-error" role="alert">{gateError}</span>}
          </section>
        )}
        {step.description && <p className="inspector-description">{step.description}</p>}
        {step.input && step.output && step.group !== 'Validation humaine' && (
          <div className="inspector-io">
            <span>{step.input}</span><ArrowRight size={13} aria-hidden="true" /><span>{step.output}</span>
          </div>
        )}
        {failureMessage && ['ECHEC', 'REJETE'].includes(step.status) && (
          <>
            <p className="inspector-message">{failureMessage}</p>
            {canRetryRun && canRetryFailedStep(step) && (
              <button
                className="button button-primary inspector-retry-button"
                disabled={retryBusy}
                onClick={() => onRetryStep(step)}
                title="Relancer ce bloc, conserver les étapes terminées puis continuer le workflow."
              >
                {retryBusy ? <LoaderCircle className="spin" size={14} /> : <RotateCcw size={14} />}
                {retryBusy ? 'Relance…' : 'Relancer'}
              </button>
            )}
            {databricksRunUrl && (
              <a className="nlq-run-link" href={databricksRunUrl} target="_blank" rel="noopener noreferrer">
                <ExternalLink size={13} /> Ouvrir le run Databricks
              </a>
            )}
          </>
        )}
        {step.id === 'A7_powerbi' && step.status === 'TERMINE' && runId && (
          <a className="button button-primary download-pbip" href={`/api/runs/${encodeURIComponent(runId)}/powerbi`}>
            <ArrowDownToLine size={14} /> Télécharger le projet PBIP
          </a>
        )}
      </div>
    </aside>
  )
}

const NLQ_SUGGESTIONS = [
  'Quel est le score moyen global des candidats ?',
  'Quelles sont les compétences les moins maîtrisées ?',
  'Quel est le taux de bonne connectivité par macro-région ?',
]

const SESSION_DAY = new Date().toDateString()
const yesterdayDate = new Date()
yesterdayDate.setDate(yesterdayDate.getDate() - 1)
const YESTERDAY = yesterdayDate.toDateString()

function makeChat() {
  return {
    id: globalThis.crypto?.randomUUID?.() || `${Date.now()}-${Math.random().toString(16).slice(2)}`,
    title: 'Nouvelle question',
    messages: [],
    createdAt: Date.now(),
  }
}

function AskBi({ chat, onMessagesChange }) {
  const [draft, setDraft] = useState('')
  const [error, setError] = useState('')
  const messagesEndRef = useRef(null)
  const pendingRequestId = [...chat.messages].reverse().find(
    (message) => message.role === 'assistant' && message.status === 'EN_COURS' && message.requestId,
  )?.requestId
  const hasPendingMessage = chat.messages.some(
    (message) => message.role === 'assistant' && ['ENVOI', 'EN_COURS'].includes(message.status),
  )

  useEffect(() => {
    messagesEndRef.current?.scrollIntoView({ behavior: 'smooth', block: 'end' })
  }, [chat.messages.length])

  useEffect(() => {
    if (!pendingRequestId) return undefined
    let active = true
    let timer

    async function poll() {
      try {
        const result = await request(`/api/ask/${encodeURIComponent(pendingRequestId)}`)
        if (!active) return
        if (result.status === 'EN_COURS') {
          timer = setTimeout(poll, 1500)
          return
        }
        onMessagesChange(chat.messages.map((message) => message.requestId === pendingRequestId
          ? {
            ...message,
            status: result.status,
            result,
          }
          : message))
      } catch (cause) {
        if (!active) return
        setError(cause.message)
        onMessagesChange(chat.messages.map((message) => message.requestId === pendingRequestId
          ? { ...message, status: 'ECHEC', error: cause.message }
          : message))
      }
    }

    poll()
    return () => {
      active = false
      clearTimeout(timer)
    }
  }, [chat.id, chat.messages, onMessagesChange, pendingRequestId])

  async function submitQuestion(question = draft) {
    const text = question.trim()
    if (text.length < 3 || text.length > 500 || hasPendingMessage) return
    setError('')
    setDraft('')
    const messageId = globalThis.crypto?.randomUUID?.() || `${Date.now()}`
    const messages = [
      ...chat.messages,
      { id: `${messageId}-question`, role: 'user', content: text },
      { id: `${messageId}-answer`, role: 'assistant', status: 'ENVOI', content: 'Envoi vers Databricks Serverless…' },
    ]
    onMessagesChange(messages)
    try {
      const started = await request('/api/ask', {
        method: 'POST',
        body: JSON.stringify({ question: text }),
      })
      if (started.refus || started.status === 'TERMINE') {
        onMessagesChange(messages.map((message) => message.id === `${messageId}-answer`
          ? { ...message, status: 'TERMINE', result: started }
          : message))
      } else {
        onMessagesChange(messages.map((message) => message.id === `${messageId}-answer`
          ? { ...message, status: 'EN_COURS', content: 'Analyse des tables Gold…', requestId: started.request_id }
          : message))
      }
    } catch (cause) {
      setError(cause.message)
      onMessagesChange(messages.map((message) => message.id === `${messageId}-answer`
        ? { ...message, status: 'ECHEC', error: cause.message }
        : message))
    }
  }

  function renderAnswer(message) {
    const result = message.result
    if (message.status === 'ENVOI' || message.status === 'EN_COURS') {
      return <p className="nlq-pending"><LoaderCircle className="spin" size={14} />{message.content}</p>
    }
    if (message.error) return <p className="nlq-error" role="alert">{message.error}</p>
    if (!result) return null
    if (result.refus) return <p className="nlq-error">{result.message}</p>
    if (result.message) return <p className="nlq-error">{result.message}</p>
    if (result.erreur) return <p className="nlq-error">{result.erreur}</p>
    const rows = result.resultat || []
    const columns = rows.length ? Object.keys(rows[0]) : []
    return (
      <div className="nlq-answer">
        {result.explication && <p>{result.explication}</p>}
        {rows.length > 0
          ? <div className="nlq-table-wrap"><table className="nlq-results">
            <thead><tr>{columns.map((column) => <th key={column}>{column.replaceAll('_', ' ')}</th>)}</tr></thead>
            <tbody>{rows.map((row, rowIndex) => <tr key={rowIndex}>
              {columns.map((column) => <td key={column}>{typeof row[column] === 'object' && row[column] !== null ? JSON.stringify(row[column]) : String(row[column] ?? '—')}</td>)}
            </tr>)}</tbody>
          </table></div>
          : <p>Aucun résultat pour cette question.</p>}
        {result.sql && <details className="nlq-sql">
          <summary>Voir la requête validée</summary>
          <pre>{result.sql}</pre>
        </details>}
        {result.databricks_run_url && <a className="nlq-run-link" href={result.databricks_run_url} target="_blank" rel="noopener noreferrer">
          <ExternalLink size={13} /> Exécution Databricks
        </a>}
      </div>
    )
  }

  return (
    <section className="nlq-page" aria-label="Ask BI">
      <div className="nlq-conversation">
        {!chat.messages.length
          ? <div className="nlq-empty">
            <h2>Posez une question sur vos données</h2>
            <div className="nlq-suggestions">
              {NLQ_SUGGESTIONS.map((suggestion) => <button key={suggestion} onClick={() => submitQuestion(suggestion)} disabled={hasPendingMessage}>{suggestion}</button>)}
            </div>
          </div>
          : <ol className="nlq-messages">
            {chat.messages.map((message) => <li className={`nlq-message ${message.role}`} key={message.id}>
              <div className="nlq-message-body">
                {message.role === 'user' ? <p>{message.content}</p> : renderAnswer(message)}
              </div>
            </li>)}
            <li ref={messagesEndRef} className="nlq-scroll-anchor" aria-hidden="true" />
          </ol>}
        <form className="nlq-composer" onSubmit={(event) => { event.preventDefault(); submitQuestion() }}>
          <textarea
            value={draft}
            maxLength={500}
            rows={2}
            placeholder="Posez une question en français…"
            aria-label="Votre question BI"
            onChange={(event) => setDraft(event.target.value)}
            onKeyDown={(event) => {
              if (event.key === 'Enter' && !event.shiftKey) {
                event.preventDefault()
                submitQuestion()
              }
            }}
          />
          <button type="submit" className="button button-primary nlq-send" disabled={draft.trim().length < 3 || hasPendingMessage} aria-label="Envoyer la question">
            <Send size={15} />
          </button>
        </form>
        {error && <p className="nlq-error nlq-form-error" role="alert">{error}</p>}
      </div>
    </section>
  )
}

function ChatHistoryGroup({ label, chats, activeChatId, activeSection, onSelect, onDelete }) {
  return (
    <section className="sidebar-history-group" aria-label={label}>
      <p className="sidebar-section-label">{label}</p>
      <div className="sidebar-history-items">
        {chats.map((chat) => <div
          className={`sidebar-chat-row ${activeChatId === chat.id && activeSection === 'ask-bi' ? 'active' : ''}`}
          key={chat.id}
        >
          <button className="sidebar-chat-title" title={chat.title} onClick={() => onSelect(chat.id)}>{chat.title}</button>
          <button
            className="sidebar-chat-delete"
            title="Delete chat"
            aria-label={`Delete ${chat.title}`}
            onClick={(event) => onDelete(event, chat.id)}
          >
            <Trash2 size={13} />
          </button>
        </div>)}
      </div>
    </section>
  )
}

function Dashboard({
  authenticated, userName, run, steps, selectedId, error, busy, gateBusy, gateError,
  onStart, onRetryStep, onLogout, onSelectStep, onDecide,
}) {
  const [sidebarOpen, setSidebarOpen] = useState(true)
  const [activeSection, setActiveSection] = useState('pipeline')
  const [chats, setChats] = useState([])
  const [activeChatId, setActiveChatId] = useState(null)
  const selected = steps.find((step) => step.id === selectedId) || null
  const status = run?.status || 'INACTIF'
  const paused = ['EN_COURS', 'EN_ATTENTE_VALIDATION'].includes(status)
  const activeChat = chats.find((chat) => chat.id === activeChatId) || null
  const todayChats = chats.filter((chat) => new Date(chat.createdAt).toDateString() === SESSION_DAY)
  const yesterdayChats = chats.filter((chat) => new Date(chat.createdAt).toDateString() === YESTERDAY)
  const olderChats = chats.filter((chat) => {
    const createdDay = new Date(chat.createdAt).toDateString()
    return createdDay !== SESSION_DAY && createdDay !== YESTERDAY
  })
  const accountEmail = userName || 'Databricks account'
  const accountInitials = accountEmail.split('@')[0]
    .split(/[^A-Za-z0-9]+/)
    .filter(Boolean)
    .slice(0, 2)
    .map((part) => part[0])
    .join('')
    .toUpperCase() || 'DB'

  function createChat() {
    const chat = makeChat()
    setChats((current) => [chat, ...current])
    setActiveChatId(chat.id)
    setActiveSection('ask-bi')
  }

  function selectSection(section) {
    setActiveSection(section)
    if (section === 'ask-bi' && !activeChatId) createChat()
  }

  const updateChatMessages = useCallback((messages) => {
    setChats((current) => current.map((chat) => chat.id === activeChatId
      ? {
        ...chat,
        messages,
        title: messages.find((message) => message.role === 'user')?.content?.slice(0, 42) || chat.title,
      }
      : chat))
  }, [activeChatId])

  function deleteChat(event, chatId) {
    event.stopPropagation()
    setChats((current) => current.filter((chat) => chat.id !== chatId))
    if (activeChatId === chatId) {
      setActiveChatId(null)
      setActiveSection('ask-bi')
    }
  }

  return (
    <div className="dashboard">
      <aside className={`app-sidebar ${sidebarOpen ? '' : 'is-collapsed'}`}>
        <div className="sidebar-brand">
          <button className="sidebar-logo-button" aria-label="Agentic BI — Workflow" title="Agentic BI" onClick={() => selectSection('pipeline')}>
            <AgenticBILogo size="sm" />
          </button>
          <button className="icon-button sidebar-toggle" aria-label={sidebarOpen ? 'Réduire le menu' : 'Agrandir le menu'} onClick={() => setSidebarOpen((open) => !open)}>
            {sidebarOpen ? <PanelLeftClose size={16} /> : <PanelLeftOpen size={16} />}
          </button>
        </div>
        <div className="sidebar-middle">
          <div className="sidebar-new-chat">
            <button className="sidebar-nav-item new-chat-button" onClick={createChat} title={!sidebarOpen ? 'New Ask BI Chat' : undefined}>
              <SquarePen size={16} />
              {sidebarOpen && <span>New Ask BI Chat</span>}
            </button>
          </div>
          <nav className="sidebar-nav" aria-label="Navigation principale">
            <button className={`sidebar-nav-item ${activeSection === 'pipeline' ? 'active' : ''}`} onClick={() => selectSection('pipeline')} title={!sidebarOpen ? 'Workflow' : undefined}>
              <Workflow size={17} />
              {sidebarOpen && <span>Workflow</span>}
            </button>
            <button className={`sidebar-nav-item ${activeSection === 'ask-bi' ? 'active' : ''}`} onClick={() => selectSection('ask-bi')} title={!sidebarOpen ? 'Ask BI (NLQ)' : undefined}>
              <MessageSquareText size={17} />
              {sidebarOpen && <span>Ask BI (NLQ)</span>}
            </button>
          </nav>
          {sidebarOpen && (todayChats.length > 0 || yesterdayChats.length > 0 || olderChats.length > 0) && (
            <div className="sidebar-chat-history">
              {todayChats.length > 0 && <ChatHistoryGroup
                label="Today"
                chats={todayChats}
                activeChatId={activeChatId}
                activeSection={activeSection}
                onSelect={(id) => { setActiveChatId(id); setActiveSection('ask-bi') }}
                onDelete={deleteChat}
              />}
              {yesterdayChats.length > 0 && <ChatHistoryGroup
                label="Yesterday"
                chats={yesterdayChats}
                activeChatId={activeChatId}
                activeSection={activeSection}
                onSelect={(id) => { setActiveChatId(id); setActiveSection('ask-bi') }}
                onDelete={deleteChat}
              />}
              {olderChats.length > 0 && <ChatHistoryGroup
                label="Previous 7 days"
                chats={olderChats}
                activeChatId={activeChatId}
                activeSection={activeSection}
                onSelect={(id) => { setActiveChatId(id); setActiveSection('ask-bi') }}
                onDelete={deleteChat}
              />}
            </div>
          )}
        </div>
        <div className="sidebar-bottom">
          <div className="sidebar-account-identity" title={accountEmail}>
            <span className="sidebar-avatar">{accountInitials}</span>
            {sidebarOpen && <span className="sidebar-account-email">{accountEmail}</span>}
          </div>
          <button className="sidebar-logout" title={!sidebarOpen ? 'Déconnexion' : undefined} onClick={onLogout} disabled={busy}>
            <LogOut className="sidebar-logout-icon" size={16} />
            {sidebarOpen && <span>Déconnexion</span>}
          </button>
        </div>
      </aside>
      <main className="workflow-main">
        {activeSection === 'pipeline' && <header className="workflow-toolbar workflow-run-toolbar">
          <button
            className="button button-primary workflow-run-button"
            disabled={!authenticated || paused || busy}
            onClick={onStart}
            title={!authenticated
              ? 'Connectez-vous à Databricks pour lancer le workflow'
              : 'Lancer un nouveau workflow depuis le début'}
          >
            {busy ? <LoaderCircle className="spin" size={15} /> : <Play size={15} />}
            Run
          </button>
        </header>}
        {activeSection === 'pipeline'
          ? <>
            {error && <div className="page-error workflow-error" role="alert"><CircleAlert size={15} />{error}</div>}
            {isDatabricksPreparing(run) && (
              <div className="workflow-preparation" role="status">
                <LoaderCircle className="spin" size={14} />
                <span>Préparation de Databricks. Les étapes du pipeline démarreront ensuite.</span>
              </div>
            )}
            <section className="pipeline-stage" aria-label="Workflow BI">
              <Suspense fallback={<div className="graph-loading"><LoaderCircle className="spin" size={16} /> Chargement…</div>}>
                <PipelineGraph steps={steps} selectedId={selectedId} onSelect={onSelectStep} />
              </Suspense>
              {selected && (
                <Inspector
                  key={`${run?.run_id || 'none'}:${selected.id}`}
                  runId={run?.run_id}
                  databricksRunUrl={run?.databricks_run_url}
                  workflowError={error}
                  databricksGateUrl={run?.databricks_gate_url}
                  databricksGateUrlError={run?.databricks_gate_url_error}
                  step={selected}
                  canRetryRun={run?.status === 'ECHEC'}
                  onRetryStep={onRetryStep}
                  retryBusy={busy}
                  onDecide={onDecide}
                  gateBusy={gateBusy}
                  gateError={gateError}
                  onClose={() => onSelectStep(null)}
                />
              )}
            </section>
          </>
          : activeChat && <AskBi key={activeChat.id} chat={activeChat} onMessagesChange={updateChatMessages} />}
      </main>
    </div>
  )
}

function initialView() {
  return 'landing'
}

function App() {
  const [view, setView] = useState(initialView)
  const [authenticated, setAuthenticated] = useState(false)
  const [userName, setUserName] = useState('')
  const [loginMessage, setLoginMessage] = useState('')
  const [loginBusy, setLoginBusy] = useState(false)
  const [definitions, setDefinitions] = useState([])
  const [run, setRun] = useState(null)
  const [selectedId, setSelectedId] = useState(null)
  const [error, setError] = useState('')
  const [gateBusy, setGateBusy] = useState(false)
  const [gateError, setGateError] = useState('')
  const [busy, setBusy] = useState(false)
  const runPollRef = useRef(null)
  const loginPollRef = useRef(null)

  useEffect(() => () => {
    if (loginPollRef.current) clearInterval(loginPollRef.current)
  }, [])

  const changeView = useCallback((next) => {
    setView(next)
    updateHash(next)
  }, [])

  const refreshRun = useCallback(async (runId) => {
    if (!runId) return null
    const result = normalizeRunProgress(await request(`/api/runs/${encodeURIComponent(runId)}`))
    setRun(result)
    window.localStorage.setItem(ACTIVE_RUN_STORAGE_KEY, result.run_id)
    return result
  }, [])

  const refreshAccount = useCallback(async () => {
    const status = await request('/api/databricks/status')
    setAuthenticated(status.authenticated)
    setUserName(status.user_name || status.display_name || '')
    setLoginMessage(status.authenticated ? '' : status.message || 'Connexion Databricks requise.')
    return status
  }, [])

  useEffect(() => {
    let active = true
    async function initialize() {
      const results = await Promise.allSettled([
        request('/api/databricks/status'),
        request('/api/steps'),
        request('/api/runs'),
      ])
      if (!active) return
      const [accountResult, stepsResult, runsResult] = results
      if (accountResult.status === 'fulfilled') {
        setAuthenticated(accountResult.value.authenticated)
        setUserName(accountResult.value.user_name || accountResult.value.display_name || '')
        setLoginMessage(accountResult.value.authenticated
          ? ''
          : accountResult.value.message || 'Connexion Databricks requise.')
      } else {
        setLoginMessage(accountResult.reason.message)
      }
      if (stepsResult.status === 'fulfilled') setDefinitions(stepsResult.value.steps || [])
      else setError(stepsResult.reason.message)
      if (runsResult.status === 'fulfilled') {
        const existingRuns = runsResult.value.runs || []
        const restoredRun = chooseRestoredRun(
          existingRuns,
          window.localStorage.getItem(ACTIVE_RUN_STORAGE_KEY),
        )
        if (restoredRun) {
          try {
            const latest = normalizeRunProgress(
              await request(`/api/runs/${encodeURIComponent(restoredRun.run_id)}`),
            )
            if (active) {
              setRun(latest)
              window.localStorage.setItem(ACTIVE_RUN_STORAGE_KEY, latest.run_id)
              setSelectedId(null)
            }
          } catch (cause) {
            if (active) setError(cause.message)
          }
        } else {
          window.localStorage.removeItem(ACTIVE_RUN_STORAGE_KEY)
        }
      } else {
        setError(runsResult.reason.message)
      }
      if (active) {
        const authenticated = accountResult.status === 'fulfilled' && accountResult.value.authenticated
        const nextView = window.location.hash === '#dashboard' && authenticated ? 'dashboard' : 'landing'
        setView(nextView)
        updateHash(nextView)
      }
    }
    initialize().catch((cause) => { if (active) setError(cause.message) })
    return () => { active = false }
  }, [])

  const steps = useMemo(() => mergeRunSteps(definitions, run), [definitions, run])

  useEffect(() => {
    if (runPollRef.current) clearInterval(runPollRef.current)
    if (!run?.run_id || !['EN_COURS', 'EN_ATTENTE_VALIDATION'].includes(run.status)) return undefined
    runPollRef.current = setInterval(() => {
      refreshRun(run.run_id).catch((cause) => setError(cause.message))
    }, 1600)
    return () => {
      if (runPollRef.current) clearInterval(runPollRef.current)
      runPollRef.current = null
    }
  }, [run?.run_id, run?.status, refreshRun])

  useEffect(() => {
    function onHashChange() {
      const next = window.location.hash.replace('#', '')
      if (['home', 'landing', 'login'].includes(next)) {
        setView('landing')
        if (next === 'login') updateHash('landing')
      } else if (next === 'dashboard') {
        setView(authenticated ? 'dashboard' : 'landing')
        if (!authenticated) updateHash('landing')
      }
    }
    window.addEventListener('hashchange', onHashChange)
    return () => window.removeEventListener('hashchange', onHashChange)
  }, [authenticated])

  async function handleLogin() {
    if (loginBusy) return
    setLoginBusy(true)
    setLoginMessage('Ouverture de la connexion Databricks…')
    try {
      const started = await request('/api/databricks/login', {
        method: 'POST',
      })
      const startedAt = Date.now()
      setLoginMessage(started.resumed
        ? 'Une connexion Databricks est déjà ouverte. Termine-la dans le navigateur puis reviens ici.'
        : 'Termine la connexion Databricks dans le navigateur puis reviens ici.')
      const pollLogin = async () => {
        try {
          const result = await request(`/api/databricks/login/${encodeURIComponent(started.login_id)}`)
          if (result.status === 'authenticated') {
            if (loginPollRef.current) clearInterval(loginPollRef.current)
            loginPollRef.current = null
            const account = await refreshAccount()
            if (!account.authenticated) {
              throw new Error(account.message || 'La connexion Databricks n’a pas été confirmée.')
            }
            setLoginMessage('Connexion réussie.')
            setLoginBusy(false)
            changeView('dashboard')
          } else if (result.status === 'login_failed') {
            if (loginPollRef.current) clearInterval(loginPollRef.current)
            loginPollRef.current = null
            setLoginMessage(result.message || 'La connexion Databricks a échoué. Réessaie depuis le navigateur OAuth.')
            setLoginBusy(false)
          } else if (Date.now() - startedAt > 120000) {
            if (loginPollRef.current) clearInterval(loginPollRef.current)
            loginPollRef.current = null
            setLoginMessage('Délai de connexion dépassé. Vérifie la fenêtre Databricks puis réessaie.')
            setLoginBusy(false)
          }
        } catch (cause) {
          if (loginPollRef.current) clearInterval(loginPollRef.current)
          loginPollRef.current = null
          setLoginMessage(cause.message)
          setLoginBusy(false)
        }
      }
      loginPollRef.current = setInterval(pollLogin, 1200)
      pollLogin()
    } catch (cause) {
      setLoginMessage(cause.message)
      setLoginBusy(false)
    }
  }

  async function handleLogout() {
    setBusy(true)
    setError('')
    try {
      await request('/api/databricks/logout', { method: 'POST' })
      setAuthenticated(false)
      setUserName('')
      setLoginMessage('')
      changeView('landing')
    } catch (cause) {
      setError(cause.message)
    } finally {
      setBusy(false)
    }
  }

  async function handleStart() {
    setBusy(true)
    setError('')
    setSelectedId(null)
    try {
      const started = await request('/api/runs', { method: 'POST', body: JSON.stringify({ execution_mode: 'databricks' }) })
      await refreshRun(started.run_id)
    } catch (cause) {
      setError(cause.message)
    } finally {
      setBusy(false)
    }
  }

  async function handleRetryStep(step) {
    if (!run?.run_id || step.status !== 'ECHEC' || run.current_step !== step.id) return
    setBusy(true)
    setError('')
    try {
      await request(`/api/runs/${encodeURIComponent(run.run_id)}/retry`, { method: 'POST' })
      setSelectedId(null)
      await refreshRun(run.run_id)
    } catch (cause) {
      setError(cause.message)
    } finally {
      setBusy(false)
    }
  }

  async function handleDecision(step, decision) {
    if (!userName.trim()) {
      setGateError('Votre compte Databricks doit fournir un identifiant pour valider.')
      return
    }
    setGateBusy(true)
    setGateError('')
    try {
      await request(`/api/runs/${encodeURIComponent(run.run_id)}/gates/${encodeURIComponent(step.id)}`, {
        method: 'POST',
        body: JSON.stringify({
          decision,
          validator: userName.trim(),
          comment: decision === 'REFAIRE' ? 'Relancer l’étape précédente à la demande du validateur.' : '',
        }),
      })
      setSelectedId(null)
      await refreshRun(run.run_id)
    } catch (cause) {
      setGateError(cause.message)
    } finally {
      setGateBusy(false)
    }
  }

  function handleSelectStep(stepId) {
    setSelectedId(stepId)
  }

  if (view === 'landing') {
    return (
      <Landing
        authenticated={authenticated}
        loginMessage={loginMessage}
        loginBusy={loginBusy}
        onStart={() => authenticated ? changeView('dashboard') : handleLogin()}
        onLogin={() => authenticated ? changeView('dashboard') : handleLogin()}
        onLogout={handleLogout}
      />
    )
  }
  return (
    <>
      <Dashboard
        authenticated={authenticated}
        userName={userName}
        run={run}
        steps={steps}
        selectedId={selectedId}
        error={error}
        busy={busy}
        gateBusy={gateBusy}
        gateError={gateError}
        onStart={handleStart}
        onRetryStep={handleRetryStep}
        onLogout={handleLogout}
        onSelectStep={handleSelectStep}
        onDecide={handleDecision}
      />
      {busy && <span className="sr-only" role="status">Action en cours…</span>}
    </>
  )
}

export default App
