import type { RunRecord, Stats, Config, StatusResponse, PipelineEvent, CsvUploadResponse } from './types'

// All fetches use `credentials: 'include'` so the session cookie set by
// /api/auth/login (HTTP-only, SameSite=Lax) travels on every request,
// including same-origin WebSocket handshakes (browsers do that natively
// without any client-side help).

export async function triggerRun(opts?: {
  notion_api_key?: string
  notion_database_id?: string
}): Promise<{ run_id: number }> {
  // Body is sent only when Notion creds are present; otherwise POST with no
  // body so the server-side default (no Notion export) applies. Creds travel
  // here once per run and are never persisted server-side.
  const hasBody = !!(opts?.notion_api_key || opts?.notion_database_id)
  const res = await fetch('/api/runs', {
    method: 'POST',
    credentials: 'include',
    ...(hasBody && {
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        notion_api_key: opts?.notion_api_key,
        notion_database_id: opts?.notion_database_id,
      }),
    }),
  })
  if (!res.ok) throw new Error(await res.text())
  return res.json()
}

export async function getRuns(limit = 20): Promise<RunRecord[]> {
  const res = await fetch(`/api/runs?limit=${limit}`, { credentials: 'include' })
  return res.json()
}

export async function getStats(): Promise<Stats> {
  const res = await fetch('/api/stats', { credentials: 'include' })
  return res.json()
}

export async function getStatus(): Promise<StatusResponse> {
  const res = await fetch('/api/status', { credentials: 'include' })
  return res.json()
}

export async function pauseRun(runId: number): Promise<StatusResponse> {
  const res = await fetch(`/api/runs/${runId}/pause`, { method: 'POST', credentials: 'include' })
  if (!res.ok) throw new Error(await res.text())
  return res.json()
}

export async function resumeRun(runId: number): Promise<StatusResponse> {
  const res = await fetch(`/api/runs/${runId}/resume`, { method: 'POST', credentials: 'include' })
  if (!res.ok) throw new Error(await res.text())
  return res.json()
}

export async function getConfig(): Promise<Config> {
  const res = await fetch('/api/config', { credentials: 'include' })
  return res.json()
}

export async function updateConfig(payload: {
  industries?: string[]
  cities?: string[]
  min_reviews?: number
  min_rating?: number
  geo_radius_miles?: number
  max_leads_per_run?: number
}): Promise<Config> {
  const res = await fetch('/api/config', {
    method: 'PUT',
    credentials: 'include',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  })
  return res.json()
}

export async function getLeads(limit = 50, offset = 0): Promise<Record<string, unknown>[]> {
  const res = await fetch(`/api/leads?limit=${limit}&offset=${offset}`, { credentials: 'include' })
  if (!res.ok) throw new Error(await res.text())
  return res.json()
}

export async function getLead(id: number): Promise<Record<string, unknown>> {
  const res = await fetch(`/api/leads/${id}`, { credentials: 'include' })
  if (!res.ok) throw new Error(await res.text())
  return res.json()
}

export async function getRunLeads(runId: number): Promise<Record<string, unknown>[]> {
  const res = await fetch(`/api/runs/${runId}/leads`, { credentials: 'include' })
  if (!res.ok) throw new Error(await res.text())
  return res.json()
}

export async function uploadCsv(
  file: File,
  opts?: { notion_api_key?: string; notion_database_id?: string },
): Promise<CsvUploadResponse> {
  const form = new FormData()
  form.append('file', file)
  if (opts?.notion_api_key) form.append('notion_api_key', opts.notion_api_key)
  if (opts?.notion_database_id) form.append('notion_database_id', opts.notion_database_id)
  const res = await fetch('/api/upload-csv', { method: 'POST', credentials: 'include', body: form })
  if (!res.ok) {
    const text = await res.text()
    throw new Error(text)
  }
  return res.json()
}

export function openRunSocket(runId: number, onEvent: (e: PipelineEvent) => void): WebSocket {
  // Same-origin URL: works in dev (Vite proxies /ws) and prod (Caddy
  // reverse-proxies /ws to the unix socket). Browser auto-attaches cookies.
  const scheme = window.location.protocol === 'https:' ? 'wss' : 'ws'
  const host = window.location.host || '127.0.0.1:8000'
  const ws = new WebSocket(`${scheme}://${host}/ws/runs/${runId}`)
  ws.onmessage = (msg) => {
    const event = JSON.parse(msg.data) as PipelineEvent
    if (event.type !== 'ping') onEvent(event)
  }
  return ws
}

export function downloadTier1Export(runId: number) {
  // window.open is a top-level navigation; cookies attach automatically.
  window.open(`/api/runs/${runId}/tier1-export`, '_blank')
}

export function downloadRunLogs(runId: number) {
  window.open(`/api/runs/${runId}/logs`, '_blank')
}
