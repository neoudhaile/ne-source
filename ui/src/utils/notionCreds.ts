// Per-user Notion creds live in browser localStorage, keyed by the logged-in
// user's id. They travel only in the request body of run-trigger / CSV-upload
// calls. Nothing ever persists them server-side. Each helper here lives at the
// boundary between local storage and the API layer.
//
// Keys (matching the convention from the pre-redesign ConfigPanel):
//     nesource.notion.apiKey:<userId>
//     nesource.notion.databaseId:<userId>

const NOTION_API_KEY_LS_PREFIX = 'nesource.notion.apiKey'
const NOTION_DB_ID_LS_PREFIX = 'nesource.notion.databaseId'

function apiKeyLS(userId: number | string): string {
  return `${NOTION_API_KEY_LS_PREFIX}:${userId}`
}

function dbIdLS(userId: number | string): string {
  return `${NOTION_DB_ID_LS_PREFIX}:${userId}`
}

export type NotionCreds = {
  notion_api_key?: string
  notion_database_id?: string
}

/** Returns the saved creds for this user (or empty object if none). */
export function readNotionFromLocalStorage(userId: number | string): NotionCreds {
  if (typeof window === 'undefined') return {}
  const k = window.localStorage.getItem(apiKeyLS(userId)) || ''
  const d = window.localStorage.getItem(dbIdLS(userId)) || ''
  return {
    notion_api_key: k || undefined,
    notion_database_id: d || undefined,
  }
}

/** Persists or clears the creds for this user. Empty string clears the key. */
export function writeNotionToLocalStorage(
  userId: number | string,
  creds: { notion_api_key: string; notion_database_id: string },
): void {
  if (typeof window === 'undefined') return
  if (creds.notion_api_key) window.localStorage.setItem(apiKeyLS(userId), creds.notion_api_key)
  else window.localStorage.removeItem(apiKeyLS(userId))
  if (creds.notion_database_id) window.localStorage.setItem(dbIdLS(userId), creds.notion_database_id)
  else window.localStorage.removeItem(dbIdLS(userId))
}

export function clearNotionFromLocalStorage(userId: number | string): void {
  if (typeof window === 'undefined') return
  window.localStorage.removeItem(apiKeyLS(userId))
  window.localStorage.removeItem(dbIdLS(userId))
}
