import { describe, it, expect, beforeEach } from 'vitest'
import {
  readNotionFromLocalStorage,
  writeNotionToLocalStorage,
  clearNotionFromLocalStorage,
} from '../utils/notionCreds'

describe('notionCreds', () => {
  beforeEach(() => {
    window.localStorage.clear()
  })

  it('returns empty object when nothing is stored', () => {
    expect(readNotionFromLocalStorage(1)).toEqual({
      notion_api_key: undefined,
      notion_database_id: undefined,
    })
  })

  it('round-trips a write then read', () => {
    writeNotionToLocalStorage(1, {
      notion_api_key: 'secret_abc',
      notion_database_id: 'db_xyz',
    })
    expect(readNotionFromLocalStorage(1)).toEqual({
      notion_api_key: 'secret_abc',
      notion_database_id: 'db_xyz',
    })
  })

  it('scopes creds by user id — user 1 does not leak to user 2', () => {
    writeNotionToLocalStorage(1, {
      notion_api_key: 'secret_1',
      notion_database_id: 'db_1',
    })
    expect(readNotionFromLocalStorage(2).notion_api_key).toBeUndefined()
    expect(readNotionFromLocalStorage(2).notion_database_id).toBeUndefined()
  })

  it('empty strings clear the key (write of "" removes)', () => {
    writeNotionToLocalStorage(1, {
      notion_api_key: 'secret_abc',
      notion_database_id: 'db_xyz',
    })
    writeNotionToLocalStorage(1, { notion_api_key: '', notion_database_id: '' })
    expect(readNotionFromLocalStorage(1)).toEqual({
      notion_api_key: undefined,
      notion_database_id: undefined,
    })
  })

  it('clearNotionFromLocalStorage removes both keys', () => {
    writeNotionToLocalStorage(1, {
      notion_api_key: 'secret_abc',
      notion_database_id: 'db_xyz',
    })
    clearNotionFromLocalStorage(1)
    expect(readNotionFromLocalStorage(1).notion_api_key).toBeUndefined()
    expect(readNotionFromLocalStorage(1).notion_database_id).toBeUndefined()
  })
})
