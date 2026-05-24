import { useState, useEffect, useCallback, useRef } from 'react'
import { Menu, Play, Pause, Loader2, GripHorizontal, Upload } from 'lucide-react'
import { triggerRun, getRuns, getStatus, getConfig, uploadCsv, pauseRun, resumeRun, downloadTier1Export, downloadRunLogs } from './api'
import { usePipelineSocket } from './hooks/usePipelineSocket'
import { useDragResize } from './hooks/useDragResize'
import { PipelineGraph } from './components/PipelineGraph'
import { LiveFeed } from './components/LiveFeed'
import { LeadsTable } from './components/LeadsTable'
import { RunHistoryDrawer } from './components/RunHistoryDrawer'
import { ConfigPanel, readNotionFromLocalStorage } from './components/ConfigPanel'
import { LeadViewer } from './components/LeadViewer'
import { useAuth } from './hooks/useAuth'
import type { RunRecord, Config, StatusResponse, PipelineEvent } from './types'

export default function App() {
  const { user } = useAuth()
  // App only renders inside AuthGate, so user is non-null.
  const userId = user!.id
  const [runs, setRuns] = useState<RunRecord[]>([])
  const [config, setConfig] = useState<Config | null>(null)
  const [status, setStatus] = useState<StatusResponse>({ active_runs: [], next_run_at: null })
  // Phase 10: each browser tab tracks ONE run (the one it triggered).
  // Reconnect after a page refresh picks the first server-side active run.
  const [currentRunId, setCurrentRunId] = useState<number | null>(null)
  const [showHistory, setShowHistory] = useState(false)
  const [showConfig, setShowConfig] = useState(false)
  const [showLeads, setShowLeads] = useState(false)
  const [triggering, setTriggering] = useState(false)
  const [uploading, setUploading] = useState(false)
  const [togglingPause, setTogglingPause] = useState(false)
  const fileInputRef = useRef<HTMLInputElement>(null)
  const [fundsAlert, setFundsAlert] = useState<PipelineEvent | null>(null)
  const fundsDismissedRef = useRef(false)

  const { events, isRunning, connect, activeRunIdRef } = usePipelineSocket()
  const { height: panelHeight, onMouseDown: onDragStart } = useDragResize(360, 80, 700)

  const refresh = useCallback(async () => {
    const [r, st, cfg] = await Promise.all([getRuns(), getStatus(), getConfig()])
    setRuns(r)
    setStatus(st)
    setConfig(cfg)
  }, [])

  useEffect(() => { refresh() }, [refresh])

  useEffect(() => {
    // If this tab is already tracking a run, leave it alone.
    if (currentRunId != null) return
    // Otherwise, if the server says THIS user has an in-flight run we
    // don't know about (e.g. after a page refresh), latch onto the first.
    if (status.active_runs.length === 0) return
    const run = status.active_runs[0]
    setCurrentRunId(run.run_id)
    connect(run.run_id, () => {
      setCurrentRunId(null)
      refresh()
    }, false)
  }, [status.active_runs, currentRunId, connect, refresh])

  useEffect(() => {
    if (fundsDismissedRef.current) return
    if (fundsAlert) return
    const fundsEvent = events.find(e => e.type === 'insufficient_funds')
    if (fundsEvent && currentRunId != null) {
      setFundsAlert(fundsEvent)
      pauseRun(currentRunId).then(s => setStatus(s)).catch(() => {})
    }
  }, [events, fundsAlert, currentRunId])

  async function handleRun() {
    setTriggering(true)
    try {
      // Notion creds (if any) come from this browser's localStorage,
      // scoped to the logged-in user, and travel only in the request
      // body — never persisted server-side.
      const { run_id } = await triggerRun(readNotionFromLocalStorage(userId))
      fundsDismissedRef.current = false
      setCurrentRunId(run_id)
      connect(run_id, () => {
        setCurrentRunId(null)
        refresh()
      })
      refresh()
    } catch (e: unknown) {
      alert(e instanceof Error ? e.message : 'Failed to start run')
    } finally {
      setTriggering(false)
    }
  }

  async function handleCsvUpload(e: React.ChangeEvent<HTMLInputElement>) {
    const file = e.target.files?.[0]
    if (!file) return
    setUploading(true)
    try {
      const result = await uploadCsv(file, readNotionFromLocalStorage(userId))
      if (result.run_id == null) {
        await refresh()
        alert(result.message || `CSV import complete: ${result.inserted} inserted, ${result.skipped} skipped.`)
        return
      }
      // Connect to WebSocket for real-time enrichment progress
      fundsDismissedRef.current = false
      setCurrentRunId(result.run_id)
      connect(result.run_id, () => {
        setCurrentRunId(null)
        refresh()
      })
      refresh()
    } catch (err: unknown) {
      alert(err instanceof Error ? err.message : 'CSV upload failed')
    } finally {
      setUploading(false)
      if (fileInputRef.current) fileInputRef.current.value = ''
    }
  }

  async function handlePauseToggle() {
    if (currentRunId == null) return
    setTogglingPause(true)
    try {
      const nextStatus = paused
        ? await resumeRun(currentRunId)
        : await pauseRun(currentRunId)
      setStatus(nextStatus)
    } catch (err: unknown) {
      alert(err instanceof Error ? err.message : 'Failed to update run state')
    } finally {
      setTogglingPause(false)
    }
  }

  // Phase 10 derived state: `running` and `paused` track THIS tab's run.
  const myRun = currentRunId != null
    ? status.active_runs.find(r => r.run_id === currentRunId)
    : undefined
  const running = isRunning || currentRunId != null
  const paused = !!myRun?.is_paused
  const otherActiveCount = status.active_runs.filter(r => r.run_id !== currentRunId).length
  const progress = (() => {
    const last = [...events].reverse().find(e => e.type === 'progress' || e.type === 'search')
    if (!last) return null
    return { index: last.index ?? 0, total: last.total ?? 1 }
  })()

  function cadenceLabel() {
    if (paused) return (
      <span className="flex items-center gap-1.5 text-yellow-400 text-sm">
        <span className="w-2 h-2 rounded-full bg-yellow-400 inline-block" /> Paused
      </span>
    )
    if (running) return (
      <span className="flex items-center gap-1.5 text-blue-400 text-sm">
        <span className="w-2 h-2 rounded-full bg-blue-400 animate-pulse inline-block" />
        Running{otherActiveCount > 0 ? ` · +${otherActiveCount} more` : ''}
      </span>
    )
    const lastDone = events.findLast((e: PipelineEvent) => e.type === 'done')
    if (lastDone) return <span className="text-gray-500 text-sm">Last run complete — {lastDone.inserted} leads added</span>
    if (status.next_run_at) return <span className="text-gray-500 text-sm">Next run: {status.next_run_at}</span>
    return <span className="text-gray-600 text-sm">No schedule set</span>
  }

  return (
    <div className="h-screen bg-gray-950 text-white flex flex-col overflow-hidden">
      {/* Header */}
      <header className="border-b border-gray-800 px-4 py-3 flex items-center justify-between flex-shrink-0">
        <div className="flex items-center gap-3">
          <button onClick={() => setShowHistory(true)} className="text-gray-400 hover:text-white p-1">
            <Menu size={20} />
          </button>
          <span className="font-semibold text-white">Ne'Source</span>
        </div>
        <div className="flex-1 flex justify-center">{cadenceLabel()}</div>
        <div className="flex items-center gap-2">
        <input
          ref={fileInputRef}
          type="file"
          accept=".csv"
          onChange={handleCsvUpload}
          className="hidden"
        />
        <button
          onClick={() => fileInputRef.current?.click()}
          disabled={uploading}
          className="flex items-center gap-1.5 text-gray-400 hover:text-white text-sm px-3 py-2 rounded-lg border border-gray-700 hover:border-gray-500 disabled:opacity-50 transition-colors"
        >
          {uploading
            ? <><Loader2 size={14} className="animate-spin" /> Importing...</>
            : <><Upload size={14} /> Upload CSV</>}
        </button>
        <button
          onClick={() => setShowLeads(true)}
          className="text-gray-400 hover:text-white text-sm px-3 py-2 rounded-lg border border-gray-700 hover:border-gray-500 transition-colors"
        >Leads</button>
        {running && (
          <button
            onClick={handlePauseToggle}
            disabled={togglingPause}
            className="flex items-center gap-1.5 text-gray-400 hover:text-white text-sm px-3 py-2 rounded-lg border border-gray-700 hover:border-gray-500 disabled:opacity-50 transition-colors"
          >
            {togglingPause
              ? <><Loader2 size={14} className="animate-spin" /> {paused ? 'Resuming...' : 'Pausing...'}</>
              : paused
                ? <><Play size={14} /> Resume</>
                : <><Pause size={14} /> Pause</>}
          </button>
        )}
        <button
          onClick={handleRun}
          disabled={running || triggering}
          className="flex items-center gap-2 bg-blue-600 hover:bg-blue-500 disabled:opacity-50 disabled:cursor-not-allowed text-white text-sm font-medium px-4 py-2 rounded-lg transition-colors"
        >
          {running || triggering
            ? <><Loader2 size={15} className="animate-spin" /> Running</>
            : <><Play size={15} /> Run Pipeline</>}
        </button>
        </div>
      </header>

      {/* Graph section — fills remaining space above the bottom panel */}
      <div className="flex-1 min-h-0 relative">
        <PipelineGraph events={events} onConfigClick={() => setShowConfig(true)} />
        {progress && (
          <div className="absolute bottom-4 left-6 right-6 z-10">
            <div className="flex justify-between text-xs text-gray-500 mb-1">
              <span>Progress</span>
              <span>{progress.index} / {progress.total} queries</span>
            </div>
            <div className="h-1.5 bg-gray-800 rounded-full overflow-hidden">
              <div
                className="h-full bg-blue-500 rounded-full transition-all duration-500"
                style={{ width: `${(progress.index / progress.total) * 100}%` }}
              />
            </div>
          </div>
        )}
      </div>

      {/* Drag handle */}
      <div
        onMouseDown={onDragStart}
        className="flex-shrink-0 h-4 flex items-center justify-center cursor-row-resize hover:bg-gray-800 transition-colors group"
      >
        <GripHorizontal size={16} className="text-gray-600 group-hover:text-gray-400 transition-colors" />
      </div>

      {/* Bottom panel — resizable */}
      <div
        className="flex-shrink-0 grid gap-4 px-6 pb-6"
        style={{ height: panelHeight, gridTemplateColumns: '1fr 2fr' }}
      >
        <div className="flex flex-col min-h-0">
          <div className="text-xs text-gray-500 uppercase tracking-wide mb-2 font-semibold">Live Feed</div>
          <div className="flex-1 min-h-0">
            <LiveFeed events={events} />
          </div>
        </div>
        <div className="flex flex-col min-h-0">
          <div className="text-xs text-gray-500 uppercase tracking-wide mb-2 font-semibold">Leads</div>
          <div className="flex-1 min-h-0">
            <LeadsTable events={events} runId={currentRunId} />
          </div>
        </div>
      </div>

      {/* Overlays */}
      {showHistory && (
        <RunHistoryDrawer
          runs={runs}
          onClose={() => setShowHistory(false)}
          onDownloadTier1={(runId) => downloadTier1Export(runId)}
          onDownloadLogs={(runId) => downloadRunLogs(runId)}
        />
      )}
      {showConfig && config && (
        <ConfigPanel
          config={config}
          onClose={() => setShowConfig(false)}
          onSave={(updated) => setConfig(updated)}
        />
      )}
      {showLeads && <LeadViewer onClose={() => setShowLeads(false)} />}

      {fundsAlert && (
        <div className="fixed inset-0 bg-black/70 flex items-center justify-center z-50">
          <div className="bg-gray-900 border border-red-500/50 rounded-2xl p-8 max-w-md mx-4 text-center space-y-4">
            <div className="text-4xl">💸</div>
            <h2 className="text-xl font-bold text-red-400">get ur money up</h2>
            <p className="text-gray-300">
              {fundsAlert.provider === 'orthogonal'
                ? 'Your Orthogonal account is out of credits. Top up to keep enrichment going.'
                : "You don't have enough USDC in your Base wallet to complete this run."}
            </p>
            <div className="bg-gray-800 rounded-lg p-4 space-y-2 text-sm">
              {fundsAlert.provider === 'orthogonal' ? (
                <>
                  <div className="flex justify-between">
                    <span className="text-gray-400">Provider:</span>
                    <span className="text-white">Orthogonal</span>
                  </div>
                  {fundsAlert.message && (
                    <div className="text-left text-gray-400 text-xs break-words">
                      {fundsAlert.message}
                    </div>
                  )}
                </>
              ) : (
                <>
                  {fundsAlert.balance !== undefined && (
                    <div className="flex justify-between">
                      <span className="text-gray-400">Balance:</span>
                      <span className="text-red-400 font-mono">${fundsAlert.balance.toFixed(2)}</span>
                    </div>
                  )}
                  {fundsAlert.estimated_cost !== undefined && (
                    <div className="flex justify-between">
                      <span className="text-gray-400">Estimated need:</span>
                      <span className="text-white font-mono">~${fundsAlert.estimated_cost.toFixed(2)}</span>
                    </div>
                  )}
                  <div className="flex justify-between">
                    <span className="text-gray-400">Wallet:</span>
                    <span className="text-gray-500 font-mono text-xs">0x254f...FBC1</span>
                  </div>
                </>
              )}
            </div>
            <p className="text-gray-500 text-xs">
              {fundsAlert.provider === 'orthogonal'
                ? 'Top up your Orthogonal credits or continue with partial enrichment.'
                : 'Fund your wallet or continue with partial enrichment.'}
            </p>
            <div className="flex gap-3 justify-center mt-2">
              <button
                onClick={() => {
                  fundsDismissedRef.current = true
                  setFundsAlert(null)
                  if (currentRunId != null) {
                    resumeRun(currentRunId).then(s => setStatus(s)).catch(() => {})
                  }
                }}
                className="px-6 py-2 bg-emerald-700 hover:bg-emerald-600 text-white rounded-lg transition-colors"
              >
                Continue Anyway
              </button>
              <button
                onClick={() => {
                  fundsDismissedRef.current = true
                  setFundsAlert(null)
                }}
                className="px-6 py-2 bg-gray-700 hover:bg-gray-600 text-white rounded-lg transition-colors"
              >
                Dismiss
              </button>
            </div>
          </div>
        </div>
      )}

    </div>
  )
}
