/**
 * Host-only persisted-event readback, not dispatch or receipt authority.
 * An existing trusted receipt owner must supply the exact selected request's
 * native event and turn witnesses; matching answer text is never attribution.
 */
import { createHash } from 'node:crypto'
import type { SessionHeader, SessionId } from '@deepseek-ai/dsh-session'
import type { SessionPersistence } from './index.ts'
import type { SessionHandle } from './handle.ts'

export interface ClosedInteractionEventExpectation {
  readonly sessionId: SessionId
  readonly headerDigest: string
  readonly inheritedEventCount: number
  readonly turnStartSeq: number
  readonly eventSeq: number
  readonly turnEndSeq: number
  readonly eventDigest: string
  readonly turnEndDigest: string
}

export interface ClosedInteractionEventReadback {
  readonly sessionId: SessionId
  readonly eventSeq: number
  readonly eventDigest: string
  readonly turnEndSeq: number
  readonly turnEndDigest: string
  readonly checkpoint: 'readback-only' | 'writer-flushed'
}

/** Digest exact native JSON data, independent of object key ordering. */
export function interactionEventDigest(value: unknown): string {
  const encoded = JSON.stringify(value, (_key, item: unknown) => {
    if (item !== null && typeof item === 'object' && !Array.isArray(item)) {
      return Object.fromEntries(Object.entries(item).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0))
    }
    return item
  })
  if (encoded === undefined) throw new Error('missing journal witness')
  return createHash('sha256').update(encoded).digest('hex')
}

/**
 * The native V4 reader materializes the documented default root depth as 0.
 * Normalize only this optional header field; never normalize event witnesses.
 * @param header - exact live or stored native header.
 * @returns digest of the canonical native header.
 */
export function interactionHeaderDigest(header: SessionHeader): string {
  return interactionEventDigest({ ...header, delegationDepth: header.delegationDepth ?? 0 })
}

function valid(expectation: ClosedInteractionEventExpectation): boolean {
  const { inheritedEventCount, turnStartSeq, eventSeq, turnEndSeq, headerDigest, eventDigest, turnEndDigest } = expectation
  return [inheritedEventCount, turnStartSeq, eventSeq, turnEndSeq].every(n => Number.isSafeInteger(n) && n >= 0)
    && turnStartSeq >= inheritedEventCount && eventSeq > turnStartSeq && turnEndSeq > eventSeq
    && turnEndSeq - turnStartSeq < 4096
    && [headerDigest, eventDigest, turnEndDigest].every(d => /^[0-9a-f]{64}$/.test(d))
}

function sameSession(handle: SessionHandle, expected: ClosedInteractionEventExpectation): boolean {
  return handle.id === expected.sessionId
    && Number(handle.inheritedEventCount) === expected.inheritedEventCount
    && interactionHeaderDigest(handle.header) === expected.headerDigest
}

/**
 * Open a fresh native read handle and prove an exact child-owned event within
 * an exact completed turn. A missing/truncated/ambiguous log stays unknown.
 * No writer is acquired, no session is resumed and no repair is attempted.
 * This alone does not prove a prior durability barrier or the original winner.
 */
export async function readClosedInteractionEvent(
  persistence: SessionPersistence,
  expectation: ClosedInteractionEventExpectation,
  signal?: AbortSignal,
): Promise<ClosedInteractionEventReadback | undefined> {
  const expected = Object.freeze({ ...expectation })
  if (!valid(expected) || signal?.aborted) return undefined
  try {
    const reader = await persistence.open(expected.sessionId, 'read', signal === undefined ? {} : { signal })
    try {
      if (!sameSession(reader, expected)) return undefined
      const length = expected.turnEndSeq - expected.turnStartSeq + 1
      const { events } = await reader.read(expected.turnStartSeq, length, signal === undefined ? {} : { signal })
      if (events.length !== length || events.some((event, offset) => Number(event.seq) !== expected.turnStartSeq + offset)) return undefined
      const start = events[0]
      const end = events[events.length - 1]
      const event = events[expected.eventSeq - expected.turnStartSeq]
      if (start?.type !== 'turn/start' || end?.type !== 'turn/end' || event === undefined
        || end.data.turn !== start.data.turn || end.data.reason.kind !== 'completed'
        || events.slice(1, -1).some(row => row.type === 'turn/start' || row.type === 'turn/end')
        || interactionEventDigest(event) !== expected.eventDigest
        || interactionEventDigest(end) !== expected.turnEndDigest || signal?.aborted) return undefined
      return { sessionId: expected.sessionId, eventSeq: expected.eventSeq, eventDigest: expected.eventDigest,
        turnEndSeq: expected.turnEndSeq, turnEndDigest: expected.turnEndDigest, checkpoint: 'readback-only' }
    } finally {
      await reader.close()
      signal?.throwIfAborted()
    }
  } catch (_error: unknown) {
    return undefined
  }
}

/**
 * Use only the exact already-owned write handle provided by the native
 * persistence owner. Never acquire another writer or flush all sessions.
 */
export async function flushAndReadClosedInteractionEvent(
  persistence: SessionPersistence,
  writer: SessionHandle,
  expectation: ClosedInteractionEventExpectation,
  signal?: AbortSignal,
): Promise<ClosedInteractionEventReadback | undefined> {
  const expected = Object.freeze({ ...expectation })
  if (!valid(expected) || signal?.aborted) return undefined
  try {
    if (writer.access !== 'write' || !sameSession(writer, expected)) return undefined
    await writer.flush(signal === undefined ? {} : { signal })
    const proof = await readClosedInteractionEvent(persistence, expected, signal)
    return proof === undefined ? undefined : { ...proof, checkpoint: 'writer-flushed' }
  } catch (_error: unknown) {
    return undefined
  }
}
