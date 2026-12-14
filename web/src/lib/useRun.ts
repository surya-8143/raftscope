import { useCallback, useState } from 'react'
import { errorText } from '../api/client'

/** Runs an API call, tracking which one is pending and the last result. */
export function useRun() {
  const [pending, setPending] = useState('')
  const [message, setMessage] = useState<{ ok: boolean; text: string } | null>(null)
  const run = useCallback(async (label: string, f: () => Promise<unknown>, done?: string) => {
    setPending(label)
    setMessage(null)
    try {
      const res = await f()
      const detail = (res as { detail?: string } | undefined)?.detail
      setMessage({ ok: true, text: done ?? detail ?? `${label}: done` })
      return res
    } catch (e) {
      setMessage({ ok: false, text: `${label}: ${errorText(e)}` })
      return undefined
    } finally {
      setPending('')
    }
  }, [])
  return { pending, message, run, setMessage }
}
