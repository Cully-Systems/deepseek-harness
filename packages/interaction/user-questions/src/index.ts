/**
 * Service Definition for the user-questions capability seam (`ctx.userQuestions`): a UI-backed service for
 * pausing an agent tool call until the human answers a question. The model-
 * facing tool lives in `@deepseek-ai/dsh-tool-ask-user`; UI packages compose
 * answerers on the Agent-scoped Cordis waterfall.
 *
 * @module @deepseek-ai/dsh-user-questions
 */

import { Context, Service } from '@deepseek-ai/cordis'
import type {} from '@deepseek-ai/dsh-agent'
import { createUserMessage, HarnessError, type MessageId, type ToolCallId, type UserMessage } from '@deepseek-ai/dsh-llm'
import type { Session } from '@deepseek-ai/dsh-session'
import { scopeTarget } from '@deepseek-ai/dsh-scope'
import { Remote, TypertRemoteService } from '@deepseek-ai/dsh-typert-protocol'
import type { Agent } from '@deepseek-ai/dsh-agent'
import type { ProjectionHandle } from '@deepseek-ai/dsh-session-projection'
import z from '@deepseek-ai/schemastery'
import { userQuestionProjectionDefinition, type UserQuestionProjectionState } from './projection.ts'
import { TimedQuestionWait } from './timed-wait.ts'

declare module '@deepseek-ai/cordis' {
  interface Context {
    userQuestions: UserQuestionService
  }

  interface Events {
    /**
     * Continued question reply queued by the native service, not yet committed.
     * @param reply - exact agent, question call, and generated message identity.
     * @mode emit
     */
    'user-questions/reply-queued'(reply: {
      readonly agent: Agent; readonly callId: ToolCallId; readonly messageId: MessageId
    }): void
  }
}

import type {
  AskUserQuestionAnswer, AskUserQuestionItem, AskUserQuestionRequestEvent, PendingUserQuestion,
} from './types.ts'

export type {
  AskUserQuestionAnswer, AskUserQuestionAnswerItem, AskUserQuestionIntent, AskUserQuestionItem,
  AskUserQuestionOption, PendingUserQuestion, SettledUserQuestion, UserQuestionProjectionView,
  UserQuestionState,
} from './types.ts'
export { isTimedAskUserQuestionSchema, TIMED_WAIT_PARAMETER } from './projection.ts'

/** Host-only review of one exact continued question. Never a wire object. */
export interface ContinuedInteractionReview {
  readonly agent: Agent
  readonly sessionId: string
  readonly callId: ToolCallId
  readonly cursor: number
  readonly bodyJson: string
  readonly expiresAt: number
}
export interface ContinuedInteractionIntent {
  readonly review: ContinuedInteractionReview
  readonly requestId: string
  readonly confirmationDigest: string
  readonly reservationDigest: string
  readonly answerJson: string
}
export interface ContinuedInteractionAuthority {
  readonly signal: AbortSignal
  readonly mayReview: (review: ContinuedInteractionReview) => boolean
  readonly verify: (intent: ContinuedInteractionIntent) => {
    readonly intent: ContinuedInteractionIntent
    readonly signal: AbortSignal
    readonly expiresAt: number
  } | undefined
}
export interface ContinuedInteractionPort {
  readonly prepare: (agent: Agent, callId: ToolCallId) => ContinuedInteractionReview | undefined
  readonly consume: (intent: ContinuedInteractionIntent) =>
    | { readonly status: 'queued'; readonly requestId: string; readonly reservationDigest: string; readonly messageId: MessageId }
    | { readonly status: 'refused' | 'unknown' }
  readonly dispose: () => void
}

/** Request for a human answer. */
export interface AskUserQuestionRequest extends AskUserQuestionRequestEvent {}

/** Timed ask result returned when the foreground answer window closes. */
export type TimedUserQuestionResult = AskUserQuestionAnswer | { pending: true; callId: ToolCallId }

/** Stable error taxonomy for user-questions failures. */
export class UserQuestionError extends HarnessError {
  constructor(message: string, code: string, options?: ErrorOptions) {
    super(message, code, options)
    this.name = 'UserQuestionError'
  }
}

function abortedQuestion(cause?: unknown): UserQuestionError {
  return new UserQuestionError(
    'ask_user_question was aborted before the user answered',
    'ASK_ABORTED',
    cause === undefined ? undefined : { cause },
  )
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function restoreUserQuestionError(reason: unknown): unknown {
  if (reason instanceof UserQuestionError) return reason
  if (isRecord(reason)
    && reason.name === 'UserQuestionError'
    && typeof reason.message === 'string'
    && typeof reason.code === 'string') {
    return new UserQuestionError(reason.message, reason.code, { cause: reason })
  }
  return reason
}

type QueuedReply = { messageId: MessageId; claimedTurn?: number }

/**
 * Mediated v1 accepts only complete ordinary answers to the exact choices.
 * Policy decisions, plan reviews, free-form input, unknown keys and ambiguous
 * option labels remain native UI-only. This does not change normal UI behavior.
 */
function acceptsMediatedAnswer(questions: readonly AskUserQuestionItem[], value: unknown): value is AskUserQuestionAnswer {
  if (questions.length < 1 || questions.length > 32 || !isRecord(value)
    || Object.keys(value).length !== 1 || !Array.isArray(value.answers)
    || value.answers.length !== questions.length) return false
  const byId = new Map<string, AskUserQuestionItem>()
  for (const question of questions) {
    const labels = question.options?.map(option => option.label)
    if (question.intent !== undefined || byId.has(question.id) || labels === undefined
      || labels.length === 0 || new Set(labels).size !== labels.length) return false
    byId.set(question.id, question)
  }
  for (const item of value.answers) {
    if (!isRecord(item) || Object.keys(item).length !== 2 || typeof item.id !== 'string'
      || !Array.isArray(item.selected) || !item.selected.every(label => typeof label === 'string')) return false
    const question = byId.get(item.id)
    if (question === undefined || item.selected.length === 0
      || (!question.multiSelect && item.selected.length !== 1)
      || new Set(item.selected).size !== item.selected.length
      || !item.selected.every(label => question.options?.some(option => option.label === label))) return false
    byId.delete(item.id)
  }
  return byId.size === 0
}

/** `ctx.userQuestions`: validation plus the scoped answerer waterfall. */
export class UserQuestionService extends TypertRemoteService {
  static Config = z.object({})
  private userQuestionProjectionHandle: ProjectionHandle<UserQuestionProjectionState> | undefined
  private readonly waits = new Map<Agent, Map<ToolCallId, TimedQuestionWait>>()
  private readonly queuedReplies = new WeakMap<Session, Map<ToolCallId, QueuedReply>>()
  private readonly forwardedQuestions = new WeakMap<object, { readonly current: () => boolean; readonly accepts: (value: unknown) => boolean }>()
  private continuedInteractionRegistration: object | undefined

  constructor(ctx: Context) {
    super(ctx, 'userQuestions')
    ctx.effect(() => () => {
      for (const calls of this.waits.values()) {
        for (const wait of calls.values()) wait.close(abortedQuestion())
      }
      this.waits.clear()
      this.continuedInteractionRegistration = undefined
    }, 'userQuestions: foreground waits')
    ctx.on('agent/inbox/claimed', ({ agent, message, turn }) => {
      const source = message.source
      if (source.kind !== 'user-question-reply') return
      const calls = this.queuedReplies.get(agent.session) ?? new Map<ToolCallId, QueuedReply>()
      const reply = calls.get(source.callId)
      if (reply === undefined) {
        calls.set(source.callId, { messageId: message.id, claimedTurn: turn })
        this.queuedReplies.set(agent.session, calls)
      } else if (reply.messageId === message.id) {
        reply.claimedTurn = turn
      }
    }, { global: true })
    ctx.on('agent/inbox/discarded', ({ agent, message }) => {
      const source = message.source
      if (source.kind === 'user-question-reply') this.releaseReply(agent.session, source.callId, message.id)
    }, { global: true })
    ctx.on('session/event', (session, event) => {
      if (event.type === 'user/message') {
        const source = event.data.source
        if (source.kind === 'user-question-reply') this.releaseReply(session, source.callId, event.data.id)
      } else if (event.type === 'turn/end') {
        const calls = this.queuedReplies.get(session)
        if (calls === undefined) return
        for (const [callId, reply] of calls) {
          if (reply.claimedTurn === event.data.turn) calls.delete(callId)
        }
      }
    }, { global: true })
  }

  private releaseReply(session: Session, callId: ToolCallId, messageId: MessageId): void {
    const calls = this.queuedReplies.get(session)
    if (calls?.get(callId)?.messageId !== messageId) return
    calls.delete(callId)
  }

  protected async [Service.init](): Promise<void> {
    const binding = this.ctx.inject(['sessionProjections'], async (ctx) => {
      this.userQuestionProjectionHandle = await ctx.sessionProjections.register(userQuestionProjectionDefinition)
      return () => { this.userQuestionProjectionHandle = undefined }
    })
    if (this.ctx.get('sessionProjections') !== undefined) await binding
  }

  private assertLiveRoot(agent: Agent): void {
    const agents = this.ctx.get('agents')
    if (agents === undefined || agents.get(agent.id) !== agent) {
      throw new UserQuestionError(
        'human interaction requires the exact live calling agent when an agent is supplied',
        'CALLER_NOT_LIVE')
    }
    if (!agents.roots().includes(agent)) {
      throw new UserQuestionError(
        'human interaction is unavailable while the calling agent is owned by another live agent; '
        + "include the unresolved question or decision in the child agent's final result",
        'DELEGATED_CALLER')
    }
  }

  /**
   * Capture only the exact native request created by ask(), never a raw
   * Cordis event carrying caller-supplied keys.
   * @param request - actual forwarded native question request.
   * @returns Host-only liveness and answer predicates, not authority.
   */
  captureForwardedQuestion(request: object): { readonly current: () => boolean; readonly accepts: (value: unknown) => boolean } | undefined {
    return this.forwardedQuestions.get(request)
  }

  private continued(agent: Agent): readonly PendingUserQuestion[] {
    return this.userQuestionProjectionHandle?.stateOf(agent.session).questions.active.filter(question => question.state === 'continued') ?? []
  }

  /** Register the existing trusted Host confirmation/reservation owner.
   * No registration or operation is available through Remote reflection.
   * @param authority - existing local authority, responsible for current grant,
   * authenticated human confirmation and durable new reservation verification.
   * @returns one revocable, exact-reference port; disabled without registration.
   */
  registerContinuedInteractionAuthority(authority: ContinuedInteractionAuthority): ContinuedInteractionPort {
    if (this.continuedInteractionRegistration !== undefined || authority.signal.aborted) {
      throw new Error('continued interaction authority unavailable')
    }
    const registration = {}
    const signal = authority.signal
    this.continuedInteractionRegistration = registration
    const active = () => this.continuedInteractionRegistration === registration && this.ctx.fiber.uid !== null && !signal.aborted
    const dispose = () => {
      signal.removeEventListener('abort', dispose)
      if (this.continuedInteractionRegistration === registration) this.continuedInteractionRegistration = undefined
    }
    signal.addEventListener('abort', dispose, { once: true })
    this.ctx.effect(() => dispose, 'userQuestions: continued interaction authority')
    const reviews = new WeakMap<ContinuedInteractionReview, Session>()
    const mayReview = authority.mayReview.bind(authority)
    const verify = authority.verify.bind(authority)
    const inspect = (agent: Agent, callId: ToolCallId, session: Session) => {
      if (!active() || agent.session !== session) return undefined
      this.assertLiveRoot(agent)
      const question = this.continued(agent).find(item => item.callId === callId)
      if (question === undefined || this.hasQueuedReply(agent, callId)) return undefined
      const bodyJson = JSON.stringify(question.questions)
      if (Buffer.byteLength(bodyJson) > 16_384) return undefined
      return { question, bodyJson, cursor: Number(session.seq) }
    }
    return Object.freeze({
      prepare: (agent, callId) => {
        try {
          const session = agent.session
          const inspected = inspect(agent, callId, session)
          if (inspected === undefined || !Number.isSafeInteger(inspected.cursor)) return undefined
          const review: ContinuedInteractionReview = Object.freeze({
            agent, sessionId: session.id, callId, cursor: inspected.cursor,
            bodyJson: inspected.bodyJson, expiresAt: Date.now() + 60_000,
          })
          if (mayReview(review) !== true) return undefined
          const current = inspect(agent, callId, session)
          if (current === undefined || current.cursor !== review.cursor || current.bodyJson !== review.bodyJson) return undefined
          reviews.set(review, session)
          return review
        } catch (_error: unknown) {
          return undefined
        }
      },
      consume: supplied => {
        const review = supplied.review
        const session = reviews.get(review)
        if (session === undefined) return { status: 'refused' } as const
        reviews.delete(review)
        let intent: ContinuedInteractionIntent
        let answer: unknown
        try {
          intent = Object.freeze({ review, requestId: supplied.requestId, confirmationDigest: supplied.confirmationDigest,
            reservationDigest: supplied.reservationDigest, answerJson: supplied.answerJson })
          const before = inspect(review.agent, review.callId, session)
          if (before === undefined || before.cursor !== review.cursor || before.bodyJson !== review.bodyJson
            || session.id !== review.sessionId || Date.now() >= review.expiresAt
            || !/^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/.test(intent.requestId)
            || !/^[a-f0-9]{64}$/.test(intent.confirmationDigest) || !/^[a-f0-9]{64}$/.test(intent.reservationDigest)
            || typeof intent.answerJson !== 'string' || Buffer.byteLength(intent.answerJson) > 16_384) return { status: 'refused' } as const
          answer = JSON.parse(intent.answerJson)
          if (JSON.stringify(answer) !== intent.answerJson || !acceptsMediatedAnswer(before.question.questions, answer)) return { status: 'refused' } as const
          const permit = verify(intent)
          if (permit === undefined || permit.intent !== intent || !(permit.signal instanceof AbortSignal)
            || permit.signal.aborted || !Number.isSafeInteger(permit.expiresAt)
            || permit.expiresAt > review.expiresAt || Date.now() >= permit.expiresAt) return { status: 'refused' } as const
          const current = inspect(review.agent, review.callId, session)
          if (current === undefined || current.cursor !== review.cursor || current.bodyJson !== review.bodyJson
            || !acceptsMediatedAnswer(current.question.questions, answer) || JSON.stringify(answer) !== intent.answerJson
            || !active() || permit.signal.aborted || Date.now() >= permit.expiresAt) return { status: 'refused' } as const
          // Same synchronous queue slot as the owner UI, no yield or callback
          // between final liveness/body validation and effect.
          const messageId = this.queueContinuedAnswer(review.agent, review.callId, current.question, answer)
          return { status: 'queued', requestId: intent.requestId, reservationDigest: intent.reservationDigest, messageId } as const
        } catch (_error: unknown) {
          return { status: 'unknown' } as const
        }
      },
      dispose,
    } satisfies ContinuedInteractionPort)
  }

  private hasQueuedReply(agent: Agent, callId: ToolCallId): boolean {
    const matches = (message: UserMessage): boolean =>
      message.source.kind === 'user-question-reply' && message.source.callId === callId
    return this.queuedReplies.get(agent.session)?.has(callId) === true
      || agent.inbox.nextTurn.some(matches) || agent.inbox.nextStep.some(matches)
  }

  /**
   * Answer a continued question. The reply is steered into the agent as a
   * user message whose source names the call; that message is also the
   * record that closes the question in the projection.
   * @param agent - Live root agent for the owning Session.
   * @param callId - Continued question identity.
   * @param answer - Complete structured answer batch, one item per question of the call.
   * @returns Whether the question is still continued; an accepted reply stays
   *   queued until the agent admits its user message.
   * @throws {UserQuestionError} `BAD_ANSWER` when the batch does not name each
   *   question of the call exactly once, or `REPLY_QUEUED` when a reply is
   *   already waiting for admission.
   */
  @Remote
  answer(agent: Agent, callId: ToolCallId, answer: AskUserQuestionAnswer): boolean {
    this.assertLiveRoot(agent)
    const question = this.continued(agent).find(item => item.callId === callId)
    if (question === undefined) return false
    this.queueContinuedAnswer(agent, callId, question, answer)
    return true
  }

  private queueContinuedAnswer(agent: Agent, callId: ToolCallId, question: PendingUserQuestion, answer: AskUserQuestionAnswer): MessageId {
    const queued = this.queuedReplies.get(agent.session)
    if (this.hasQueuedReply(agent, callId)) {
      throw new UserQuestionError('a reply is already queued for this question', 'REPLY_QUEUED')
    }
    // The gateway validated the batch's shape from the type; the model-facing
    // contract also promises one item per question, which only this owner of
    // the asked questions can check before the batch reaches the model.
    const answered = new Set(answer.answers.map(item => item.id))
    if (answered.size !== answer.answers.length
      || question.questions.length !== answer.answers.length
      || !question.questions.every(item => answered.has(item.id))) {
      throw new UserQuestionError(
        `the answer batch for ${callId} must name each of its ${String(question.questions.length)} questions exactly once`,
        'BAD_ANSWER')
    }
    const message = createUserMessage({
      source: { kind: 'user-question-reply', callId, outcome: 'answered' },
      content: [{
        type: 'text',
        text: JSON.stringify({
          kind: 'answer_to_pending_question', tool: 'ask_user_question', callId,
          questions: question.questions, answers: answer.answers,
        }),
      }],
    })
    const calls = queued ?? new Map<ToolCallId, QueuedReply>()
    calls.set(callId, { messageId: message.id })
    this.queuedReplies.set(agent.session, calls)
    try {
      agent.steer(message)
    } catch (error: unknown) {
      this.releaseReply(agent.session, callId, message.id)
      throw error
    }
    // Observe the message produced by this invocation, not a later inbox match.
    try {
      this.ctx.emit('user-questions/reply-queued', { agent, callId, messageId: message.id })
    } catch (_error: unknown) {
      // Observers cannot change the result of a successful native steer.
      this.ctx.logger.warn('user-questions: reply queue observer failed')
    }
    return message.id
  }

  /**
   * Let one answer UI hold a live timed wait. Closing the stream releases its claim.
   * @param agent - Live root agent owning the question.
   * @param callId - Foreground tool call to attach to.
   * @param signal - Remote stream cancellation, including Client disconnect.
   * @returns One Host-computed remaining duration, or no frames once the wait ended.
   */
  @Remote({ mode: 'stream' })
  async *attachWait(agent: Agent, callId: ToolCallId, signal: AbortSignal): AsyncIterable<{ remainingMs: number }> {
    this.assertLiveRoot(agent)
    const wait = this.waits.get(agent)?.get(callId)
    if (wait !== undefined) yield* wait.attach(signal)
  }

  /**
   * Foreground wait whose first settlement the Client decides: the Client
   * rejects with `ASK_TIMED_OUT` when its countdown ends, and this method maps
   * that code to the pending result.
   * @param request - Questions, live owner agent, and abort signal.
   * @param callId - Tool call identity the Client card is keyed by.
   * @param timeoutMs - Positive foreground wait in milliseconds.
   * @returns The answer when it arrives inside the window, otherwise a pending
   *   result, also when no connected Client claimed the request by the deadline.
   * @throws {UserQuestionError} `BAD_TIMEOUT` for a non-integer, non-positive,
   *   or oversized wait.
   */
  async askTimed(
    request: AskUserQuestionRequest & { agent: Agent },
    callId: ToolCallId,
    timeoutMs: number,
  ): Promise<TimedUserQuestionResult> {
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 2_147_483_647) {
      throw new UserQuestionError('timeout must fit a positive platform timer', 'BAD_TIMEOUT')
    }
    this.assertLiveRoot(request.agent)
    const calls = this.waits.get(request.agent) ?? new Map<ToolCallId, TimedQuestionWait>()
    if (calls.has(callId)) throw new UserQuestionError('the question call already has a foreground wait', 'DUPLICATE_WAIT')
    const wait = new TimedQuestionWait(Date.now() + timeoutMs, request.signal,
      new UserQuestionError('ask_user_question timed out before the user answered', 'ASK_TIMED_OUT'))
    calls.set(callId, wait)
    this.waits.set(request.agent, calls)
    try {
      try {
        return await this.ask({ ...request, signal: wait.signal, wait: { callId, timed: true } })
      } catch (error) {
        if (wait.signal.aborted) throw wait.signal.reason
        if (error instanceof UserQuestionError && error.code === 'NO_PROVIDER') {
          await wait.done
          throw wait.signal.reason
        }
        throw error
      }
    } catch (error) {
      if (error instanceof UserQuestionError && error.code === 'ASK_TIMED_OUT') return { pending: true, callId }
      if (wait.signal.aborted) throw abortedQuestion(error)
      throw error
    } finally {
      wait.close(abortedQuestion())
      calls.delete(callId)
      if (calls.size === 0) this.waits.delete(request.agent)
    }
  }

  /**
   * Ask the scoped answerer waterfall and wait for the user's answer.
   *
   * When a caller supplies an agent, human interaction is valid only for the
   * exact live runtime root. Runtime ownership, not durable session lineage,
   * decides this boundary: an owned child has no human answerer and would
   * block forever, while a lineage-bearing session resumed as a new runtime
   * root may ask normally.
   *
   * @param request Questions, owner agent, and abort signal.
   * @returns The answer chosen or typed by the human.
   * @throws {UserQuestionError} code `ASK_ABORTED` when the supplied signal
   *   is already or becomes aborted, `CALLER_NOT_LIVE` when a supplied agent
   *   is not the registry's exact live instance, or `DELEGATED_CALLER` when
   *   that live agent is owned by another agent.
   */
  async ask(request: AskUserQuestionRequest): Promise<AskUserQuestionAnswer> {
    if (request.signal?.aborted) {
      throw abortedQuestion()
    }
    if (request.questions.length === 0) {
      throw new UserQuestionError('ask_user_question requires at least one question', 'EMPTY_QUESTIONS')
    }
    const agent = request.agent
    if (agent !== undefined) this.assertLiveRoot(agent)
    for (const question of request.questions) {
      const intent = question.intent
      if (intent === undefined) continue
      const labels = intent.kind === 'approval'
        ? [intent.approve, intent.reject, ...intent.always === undefined ? [] : [intent.always]]
        : [intent.approve]
      const options = question.options ?? []
      const unoffered = labels.find(label => !options.some(option => option.label === label))
      if (unoffered !== undefined) {
        if (intent.kind === 'plan-review') {
          throw new UserQuestionError(
            `question ${question.id} declares intent ${intent.kind} whose approve label `
            + `${JSON.stringify(intent.approve)} names none of its options`,
            'BAD_INTENT')
        }
        throw new UserQuestionError(`question ${question.id} declares intent ${intent.kind} whose action label `
          + `${JSON.stringify(unoffered)} names none of its options`, 'BAD_INTENT')
      }
      if (question.detail === undefined) {
        const detail = intent.kind === 'approval' ? 'scope detail it requires' : 'detail it reviews'
        throw new UserQuestionError(`question ${question.id} declares intent ${intent.kind} without the ${detail}`, 'BAD_INTENT')
      }
      if (intent.kind === 'approval') {
        if (request.questions.length !== 1) {
          throw new UserQuestionError(`approval presentation requires one question; received ${request.questions.length}`, 'BAD_INTENT')
        }
        if (question.multiSelect === true) {
          throw new UserQuestionError(`approval question ${question.id} does not support multiSelect`, 'BAD_INTENT')
        }
        if (request.wait !== undefined) {
          throw new UserQuestionError(`approval question ${question.id} requires a blocking request without wait`, 'BAD_INTENT')
        }
        if (new Set(labels).size !== labels.length) {
          throw new UserQuestionError(`approval question ${question.id} requires distinct action labels; received ${JSON.stringify(labels)}`, 'BAD_INTENT')
        }
        if (options.length !== labels.length) {
          throw new UserQuestionError(`approval question ${question.id} requires ${labels.length} options matching its actions; received ${options.length}`, 'BAD_INTENT')
        }
      }
    }
    const noAnswerer = () => Promise.reject(new UserQuestionError(
      'no user-questions answerer accepted the request',
      'NO_PROVIDER',
    ))
    const forwarded = agent === undefined ? undefined : { ...request, agent }
    if (forwarded !== undefined && agent !== undefined && forwarded.wait !== undefined) {
      const callId = forwarded.wait.callId
      const session = agent.session
      this.forwardedQuestions.set(forwarded, {
        current: () => {
          try {
            this.assertLiveRoot(agent)
            if (!this.forwardedQuestions.has(forwarded) || agent.session !== session || forwarded.signal?.aborted) return false
            const active = this.userQuestionProjectionHandle?.stateOf(session).questions.active.find(q => q.callId === callId)
            if (active?.state !== 'open' || JSON.stringify(active.questions) !== JSON.stringify(forwarded.questions)) return false
            if (forwarded.wait?.timed === true) {
              const wait = this.waits.get(agent)?.get(callId)
              return wait !== undefined && !wait.signal.aborted && Date.now() < wait.deadline
            }
            return true
          } catch (_error: unknown) {
            return false
          }
        },
        accepts: value => acceptsMediatedAnswer(forwarded.questions, value),
      })
    }
    try {
      return await (agent === undefined || forwarded === undefined
        ? this.ctx.waterfall('user-questions/request', request, noAnswerer)
        : this.ctx.waterfall(
          scopeTarget(agent, agent),
          'user-questions/request',
          forwarded,
          noAnswerer,
        ))
    } catch (error) {
      const restored = restoreUserQuestionError(error)
      if (restored instanceof UserQuestionError) throw restored
      if (request.signal?.aborted) {
        throw abortedQuestion(error)
      }
      throw restored
    } finally {
      if (forwarded !== undefined) this.forwardedQuestions.delete(forwarded)
    }
  }
}

export default UserQuestionService
