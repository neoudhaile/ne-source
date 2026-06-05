import { describe, it, expect, beforeEach } from 'vitest'
import { renderHook, act } from '@testing-library/react'
import { useRoute, _clearPersistedRouteForTests } from '../hooks/useRoute'

describe('useRoute', () => {
  beforeEach(() => {
    _clearPersistedRouteForTests()
  })

  it('defaults to home when nothing is persisted', () => {
    const { result } = renderHook(() => useRoute())
    expect(result.current.route).toEqual({ screen: 'home', params: {} })
  })

  it('goto updates the screen and params', () => {
    const { result } = renderHook(() => useRoute())
    act(() => result.current.goto('detail', { leadId: 'L-3401' }))
    expect(result.current.route).toEqual({ screen: 'detail', params: { leadId: 'L-3401' } })
  })

  it('persists the route to localStorage and restores on remount', () => {
    const first = renderHook(() => useRoute())
    act(() => first.result.current.goto('crm'))
    first.unmount()

    const second = renderHook(() => useRoute())
    expect(second.result.current.route.screen).toBe('crm')
  })

  it('ignores garbage in localStorage and falls back to home', () => {
    window.localStorage.setItem('nesource.route', '{not valid json')
    const { result } = renderHook(() => useRoute())
    expect(result.current.route.screen).toBe('home')
  })

  it('rejects an unknown persisted screen id', () => {
    window.localStorage.setItem('nesource.route', JSON.stringify({ screen: 'bogus' }))
    const { result } = renderHook(() => useRoute())
    expect(result.current.route.screen).toBe('home')
  })

  it('preserves params after goto with no params (defaults to empty)', () => {
    const { result } = renderHook(() => useRoute())
    act(() => result.current.goto('config'))
    expect(result.current.route).toEqual({ screen: 'config', params: {} })
  })
})
