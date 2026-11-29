/**
 * Offline Host receipt consumer, for the existing interaction owner.
 * This verifier is not an authority issuer or an exported Remote endpoint.
 * The caller must supply a previously authenticated native winner/reservation.
 */
import { createHash } from 'node:crypto'
import type { Context } from '@deepseek-ai/cordis'
import type { Session, SessionEvent, SessionHeader } from '@deepseek-ai/dsh-session'
import type { SessionHandle, SessionPersistence } from '@deepseek-ai/dsh-session-persistence'

type Native =
  | { readonly kind: 'approval'; readonly id: string; readonly callId: string; readonly outcome: 'allowed-once' | 'rejected' }
  | { readonly kind: 'blocking-question'; readonly callId: string; readonly answerJson: string }
  | { readonly kind: 'continued-question'; readonly callId: string; readonly messageId: string; readonly answerJson: string }

export interface JournalExpectation {
  readonly sessionId: string
  readonly cursor: number
  readonly requestId: string
  readonly reservationDigest: string
  readonly native: Native
}

export type JournalResult = { readonly status: 'unknown' } | {
  readonly status: 'durable-match'
  readonly requestId: string
  readonly reservationDigest: string
  readonly sessionId: string
  readonly eventSeq: number
  readonly terminalSeq: number
  readonly evidenceDigest: string
}

const UNKNOWN = Object.freeze({ status: 'unknown' } as const)
const MAX_EVENTS = 16_384
const MAX_ANSWER_BYTES = 16_384

function canonical(value: unknown): string {
  if (value === null || typeof value === 'boolean' || typeof value === 'string') return JSON.stringify(value)
  if (typeof value === 'number' && Number.isFinite(value)) return JSON.stringify(value)
  if (Array.isArray(value)) return '[' + value.map(canonical).join(',') + ']'
  if (typeof value !== 'object' || value === null) throw Error('invalid JSON value')
  const record = value as Record<string, unknown>
  return '{' + Object.keys(record).sort().map(key => JSON.stringify(key) + ':' + canonical(record[key])).join(',') + '}'
}
function sameJson(a: unknown, b: unknown): boolean {
  return canonical(a) === canonical(b)
}
function decodeText(message: { readonly content: readonly unknown[] }): Record<string, unknown> | undefined {
  if (message.content.length !== 1) return undefined
  const block = message.content[0]
  if (typeof block !== 'object' || block === null || !('type' in block) || block.type !== 'text' || !('text' in block) || typeof block.text !== 'string' || Buffer.byteLength(block.text) > MAX_ANSWER_BYTES * 3) return undefined
  const value: unknown = JSON.parse(block.text)
  return typeof value === 'object' && value !== null && !Array.isArray(value) ? value as Record<string, unknown> : undefined
}
function digest(value: unknown): string {
  return createHash('sha256').update(canonical(value)).digest('hex')
}

/**
 * Check the physically read native log against an independently bound winner.
 * The exact event is necessary, not enough: a successful enclosing turn must
 * also be stored. This intentionally leaves interrupted/open tails unknown.
 * @param expected - trusted, immutable selection/reservation expectation.
 * @param header - exact stored session header.
 * @param events - contiguous raw persisted prefix, never repaired projections.
 * @returns correlated evidence or unknown; never a new dispatch permission.
 */
export function verifyPersistedJournal(expected: JournalExpectation, header: SessionHeader, events: readonly SessionEvent[]): JournalResult {
  try {
    if (header.id !== expected.sessionId || header.isSeeded || header.origin === 'subagent'
      || !Number.isSafeInteger(expected.cursor) || expected.cursor < 0
      || !/^[a-f0-9-]{36}$/.test(expected.requestId)
      || !/^[a-f0-9]{64}$/.test(expected.reservationDigest)
      || events.length > MAX_EVENTS || events.some((e,i)=>Number(e.seq)!==i)) return UNKNOWN
    const native = expected.native
    const callId = native.callId
    if (!callId || callId.length > 200) return UNKNOWN
    let opened: number | undefined
    let askSeq: number | undefined
    let callSeq: number | undefined
    let callTurn: number | undefined
    let callStep: number | undefined
    let pendingSeq: number | undefined
    let match: SessionEvent | undefined
    let matchTurn: number | undefined
    let end: SessionEvent | undefined
    const answer: unknown = native.kind === 'approval' ? undefined : JSON.parse(native.answerJson)
    if (native.kind !== 'approval' && Buffer.byteLength(native.answerJson)>MAX_ANSWER_BYTES) return UNKNOWN
    for (const event of events) {
      if (event.type === 'turn/start') {
        if (opened !== undefined) return UNKNOWN
        opened = event.data.turn
      } else if (event.type === 'turn/end') {
        if (opened !== event.data.turn) return UNKNOWN
        if (match !== undefined && matchTurn === opened && end === undefined) {
          if (event.data.reason.kind !== 'completed') return UNKNOWN
          end = event
        }
        opened = undefined
      } else if (native.kind === 'approval') {
        if (event.type === 'approval/asked' && event.data.id === native.id) {
          if (askSeq !== undefined || opened === undefined || event.data.callId !== callId || event.seq >= expected.cursor) return UNKNOWN
          askSeq = event.seq
          callTurn = opened
        }
        if (event.type === 'approval/decided' && event.data.id === native.id) {
          if (match !== undefined || askSeq === undefined || event.seq < expected.cursor || opened === undefined || opened !== callTurn || event.data.outcome !== native.outcome) return UNKNOWN
          match = event
          matchTurn = opened
        }
      } else {
        if (event.type === 'tool/call' && event.data.callId === callId) {
          if (callSeq !== undefined || event.data.name !== 'ask_user_question' || opened !== event.data.turn || event.seq >= expected.cursor) return UNKNOWN
          callSeq = event.seq
          callTurn = event.data.turn
          callStep = event.data.step
        }
        if (event.type === 'tool/result' && event.data.message.toolCallId === callId) {
          if (callSeq === undefined || opened !== callTurn || event.data.turn !== callTurn || event.data.step !== callStep || event.data.message.isError) return UNKNOWN
          const content = decodeText(event.data.message)
          if (native.kind === 'blocking-question') {
            if (match !== undefined || event.seq < expected.cursor || content === undefined || !sameJson(content, answer)) return UNKNOWN
            match = event
            matchTurn = opened
          } else {
            if (pendingSeq !== undefined || event.seq >= expected.cursor || content?.pending !== true || content.callId !== callId) return UNKNOWN
            pendingSeq = event.seq
          }
        }
        if (native.kind === 'continued-question' && event.type === 'user/message'
          && event.data.source.kind === 'user-question-reply' && event.data.source.callId === callId) {
          if (match !== undefined || opened === undefined || pendingSeq === undefined
            || event.seq < expected.cursor || event.data.id !== native.messageId
            || event.data.source.outcome !== 'answered') return UNKNOWN
          const content = decodeText(event.data)
          if (content?.kind !== 'answer_to_pending_question' || content.tool !== 'ask_user_question'
            || content.callId !== callId || !sameJson({answers: content.answers}, answer)) return UNKNOWN
          match = event
          matchTurn = opened
        }
      }
    }
    if (match === undefined || end === undefined || end.seq <= match.seq) return UNKNOWN
    return Object.freeze({status:'durable-match',requestId:expected.requestId,
      reservationDigest:expected.reservationDigest,sessionId:expected.sessionId,
      eventSeq:Number(match.seq),terminalSeq:Number(end.seq),
      evidenceDigest:digest({sessionId:header.id,requestId:expected.requestId,reservationDigest:expected.reservationDigest, native, event:match,terminal:end})})
  } catch (_error: unknown) {
    return UNKNOWN
  }
}

/**
 * Owner-scoped barrier followed by a fresh read. Refuse absent/wrong writers,
 * replaced storage, revocation, fork history and all ambiguous failures.
 * No all-session flush and no write-handle acquisition by the receipt consumer.
 * @param ctx - the live Host context.
 * @param session - exact session object already owned by the native writer.
 * @param writer - the actual owner-provided active per-session write handle.
 * @param expected - trusted exact winner/reservation.
 * @param current - trusted authority and writer-lifetime predicate.
 * @returns exact journal evidence after durability, or unknown.
 */
export async function verifyAfterOwnerFlush(ctx: Context, session: Session,
  writer: SessionHandle | undefined, expected: JournalExpectation,
  current: () => boolean): Promise<JournalResult> {
  try {
    const persistence = ctx.get('sessionPersistence')
    if (persistence === undefined || writer === undefined || writer.access !== 'write'
      || writer.id !== session.id || session.id !== expected.sessionId
      || writer.inheritedEventCount !== 0 || !sameJson(writer.header,session.header)) return UNKNOWN
    // Copy only bounded trusted correlation; callers cannot change it across awaits.
    const sealed = JSON.parse(canonical(expected)) as JournalExpectation
    const active = () => current() && ctx.get('sessionPersistence')?.identity === persistence.identity
      && ctx.get('sessions')?.get(session.id) === session
    if (!active() || !await ctx.sessions.flush(session)) return UNKNOWN
    if (!active()) return UNKNOWN
    // The existing per-session writer owns durability. A true listener count
    // from SessionStore.flush alone says nothing about persistence.
    await writer.flush()
    if (!active()) return UNKNOWN
    const evidence = await readPersisted(persistence, session.id, sealed)
    return active() ? evidence : UNKNOWN
  } catch (_error: unknown) {
    return UNKNOWN
  }
}

/**
 * Read the existing stored journal after the owner has independently established
 * the durability barrier or reconciled a quiescent crashed writer. This read
 * never asserts that quiescence or that a flush actually happened.
 * @param persistence - verified existing persistence instance.
 * @param sessionId - exact native session identity.
 * @param expected - trusted exact winner/reservation.
 * @returns bounded journal match, not authority to dispatch or retry.
 */
export async function readPersisted(persistence: SessionPersistence,
  sessionId: Session['id'], expected: JournalExpectation): Promise<JournalResult> {
  try {
    if (sessionId !== expected.sessionId) return UNKNOWN
    const reader = await persistence.open(sessionId,'read')
    let result: JournalResult
    try {
      if (reader.id !== sessionId || reader.inheritedEventCount !== 0) return UNKNOWN
      const read = await reader.read(0, MAX_EVENTS + 1)
      result = verifyPersistedJournal(expected, reader.header, read.events)
    } finally {
      await reader.close()
    }
    return result
  } catch (_error: unknown) {
    return UNKNOWN
  }
}
