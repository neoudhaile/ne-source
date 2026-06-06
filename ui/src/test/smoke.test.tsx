import { describe, it, expect } from 'vitest'
import { render, screen } from '@testing-library/react'

describe('test runner smoke', () => {
  it('renders a React element and matches jest-dom assertions', () => {
    render(<p>hello vitest</p>)
    expect(screen.getByText('hello vitest')).toBeInTheDocument()
  })
})
