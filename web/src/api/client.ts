// Small fetch wrapper for the gateway's REST API.

export class ApiError extends Error {
  readonly status: number
  readonly leader?: number

  constructor(status: number, message: string, leader?: number) {
    super(message)
    this.status = status
    this.leader = leader
  }
}

async function request<T>(method: string, path: string, body?: unknown, raw = false): Promise<T> {
  const init: RequestInit = { method }
  if (body !== undefined) {
    init.body = raw ? String(body) : JSON.stringify(body)
    init.headers = { 'Content-Type': raw ? 'application/octet-stream' : 'application/json' }
  }
  const resp = await fetch(path, init)
  const text = await resp.text()
  let data: unknown = undefined
  try {
    data = text ? JSON.parse(text) : undefined
  } catch {
    data = text
  }
  if (!resp.ok) {
    const err = data as { error?: string; leader?: number } | undefined
    throw new ApiError(resp.status, err?.error ?? `${resp.status} ${resp.statusText}`, err?.leader)
  }
  return data as T
}

export const api = {
  get: <T>(path: string) => request<T>('GET', path),
  post: <T>(path: string, body?: unknown) => request<T>('POST', path, body),
  put: <T>(path: string, body?: unknown) => request<T>('PUT', path, body),
  putRaw: <T>(path: string, body: string) => request<T>('PUT', path, body, true),
  del: <T>(path: string) => request<T>('DELETE', path),
}

export function errorText(e: unknown): string {
  if (e instanceof ApiError) {
    return e.leader ? `${e.message} (leader is n${e.leader})` : e.message
  }
  return e instanceof Error ? e.message : String(e)
}

/** encodeKey keeps slashes, which the gateway's /api/kv/{key...} accepts. */
export function encodeKey(key: string): string {
  return key.split('/').map(encodeURIComponent).join('/')
}
