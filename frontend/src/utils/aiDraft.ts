// The AI settings form: the `[ai]` base URL, default model and timeout as text fields.

import type { AiSettings } from '../types/notebook'

export interface AiDraft {
  baseUrl: string
  model: string
  timeoutSeconds: string
}

/** The body of `PUT /ai`: an empty field is `null`, which removes that key. */
export interface AiSettingsRequest {
  base_url: string | null
  model: string | null
  timeout_seconds: number | null
}

function text(value: unknown): string | null {
  return typeof value === 'string' && value ? value : null
}

/** The notebook state's `ai`, as the server sends it. */
export function parseAiSettings(raw: unknown): AiSettings {
  const ai = raw && typeof raw === 'object' ? (raw as Record<string, unknown>) : {}
  const timeout = ai.timeout_seconds
  return {
    baseUrl: text(ai.base_url),
    model: text(ai.model),
    timeoutSeconds: typeof timeout === 'number' ? timeout : null,
    apiKeySet: ai.api_key_set === true,
  }
}

export function settingsToDraft(settings: AiSettings): AiDraft {
  return {
    baseUrl: settings.baseUrl ?? '',
    model: settings.model ?? '',
    timeoutSeconds: settings.timeoutSeconds === null ? '' : String(settings.timeoutSeconds),
  }
}

export function trimDraft(draft: AiDraft): AiDraft {
  return {
    baseUrl: draft.baseUrl.trim(),
    model: draft.model.trim(),
    timeoutSeconds: draft.timeoutSeconds.trim(),
  }
}

// As the route's `_http_url`: `http://` spelled out, no whitespace, a host, a valid port.
function httpUrl(value: string): boolean {
  if (!/^https?:\/\//i.test(value) || /\s/.test(value)) return false
  try {
    const url = new URL(value)
    return ['http:', 'https:'].includes(url.protocol) && url.hostname !== ''
  } catch {
    return false // not a URL
  }
}

/** Why the draft cannot be saved, as the server would refuse it; `null` when it can. */
export function aiDraftProblem(draft: AiDraft): string | null {
  const { baseUrl, timeoutSeconds } = trimDraft(draft)
  if (baseUrl && !httpUrl(baseUrl)) {
    return 'Base URL must be an http(s) URL, e.g. http://localhost:11434/v1'
  }
  if (timeoutSeconds) {
    const seconds = Number(timeoutSeconds)
    if (!Number.isFinite(seconds) || seconds <= 0) {
      return 'Timeout must be a positive number of seconds'
    }
  }
  return null
}

export function draftToRequest(draft: AiDraft): AiSettingsRequest {
  const { baseUrl, model, timeoutSeconds } = trimDraft(draft)
  return {
    base_url: baseUrl || null,
    model: model || null,
    timeout_seconds: timeoutSeconds ? Number(timeoutSeconds) : null,
  }
}
