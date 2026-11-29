/** Host BFF entry and Loader shell for the Remote contribution assembly. */

import { homedir } from 'node:os'
import type { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import type {
  TypertRemoteEventDispatch,
  TypertRemoteEventInvocation,
  TypertRemoteEventOutcome,
  TypertRemoteEventSource,
  TypertRemoteOwnerSelection,
  TypertHostInteraction,
  TypertMediatedSelection,
} from '@deepseek-ai/dsh-api-gateway'
import { Deque } from '@deepseek-ai/dsh-deque'
import { carrierKeyOf } from '@deepseek-ai/dsh-scope'
import { isJsonValue, type JsonValue } from '@deepseek-ai/dsh-util-values'
import { API_REMOTE_FORWARDED_EVENTS } from './remote-events.ts'

// The owner packages' client-safe `./types` exports carry the cordis `Events`
// declarations for every allowlisted event. Pulling them into this face is what
// makes the shape assertion below judge real signatures rather than an empty
// event vocabulary.
import type {} from '@deepseek-ai/dsh-commands/types'
import type {} from '@deepseek-ai/dsh-cordis-host-runner/types'
import type {} from '@deepseek-ai/dsh-credentials/types'
import type {} from '@deepseek-ai/dsh-goal/types'
import type {} from '@deepseek-ai/dsh-llm/types'
import type {} from '@deepseek-ai/dsh-agent-preset-registry/types'
import type {} from '@deepseek-ai/dsh-permission-presets/types'
import type {} from '@deepseek-ai/dsh-settings/types'
import type { ApprovalRequest } from '@deepseek-ai/dsh-user-approval'
import type { AskUserQuestionRequestEvent } from '@deepseek-ai/dsh-user-questions/types'
export type {} from '@deepseek-ai/dsh-api-session-controller/types'

export { API_REMOTE_FORWARDED_EVENTS } from './remote-events.ts'
export type { ApiRemoteForwardedEvent } from './types.ts'

/** Host-only observation of a native owner selection, not a settlement receipt. */
export interface OwnerInteractionSelection {
  readonly agent: Agent
  readonly native: { readonly kind: 'approval' | 'question'; readonly id: string }
  readonly winner: TypertRemoteOwnerSelection
}

declare module '@deepseek-ai/cordis' {
  interface Events {
    /**
     * One correlated owner delivery selected by the Gateway.
     * @param selection - process-local native identity and winning delivery.
     * @mode emit
     */
    'api-remotes/owner-interaction-selected'(selection: OwnerInteractionSelection): void
    /** Host-only observation of a guarded mediation selection, not a durable result. */
    'api-remotes/mediated-interaction-selected'(selection: {
      readonly agent: Agent
      readonly native: OwnerInteractionSelection['native']
      readonly winner: TypertMediatedSelection
    }): void
  }
}

/** Required Host service: the Gateway owns the physical Remote stream mux. */
export const inject = ['typertGateway']

/** Host plugin body registering this application's selected Cordis event source. */
export function apply(ctx: Context): void {
  ctx.effect(
    () => ctx.typertGateway.registerRemoteEvents(remoteEventSource(ctx), { home: homedir() }),
    'api-remotes: forwarded Cordis event source',
  )
}

/** Create the sole queue and listener set consumed by the registered Gateway. */
function remoteEventSource(ctx: Context): TypertRemoteEventSource {
  return (signal) => {
    const queue = new RemoteEventQueue()
    const disposers = API_REMOTE_FORWARDED_EVENTS.map((entry) => {
      const { event, mode } = entry
      if (mode === 'emit') {
        const resources = 'resources' in entry ? entry.resources : undefined
        return ctx.on(event as never, ((...args: unknown[]) => {
          queue.push({ event, args: assertJsonArgs(event, args), ...resources === undefined ? {} : { resources } })
        }) as never)
      }
      return ctx.on(event as never, (function (
        this: unknown,
        request: object,
        next: () => unknown,
      ) {
        const carrierAgent = carrierKeyOf(this)
        if (carrierAgent === undefined) return next()
        const agent = (request as { readonly agent?: Agent }).agent
        if (agent === undefined || agent !== carrierAgent) {
          throw new TypeError(`forwarded scoped event ${JSON.stringify(event)} must carry its Agent directly`)
        }
        // Capture in the original dispatch context, before the asynchronous queue.
        // Never trust a field supplied by the request or a later client response.
        const approvalAudit = event === 'approval/request'
          ? ctx.get('approval')?.captureForwardedAudit?.(request)
          : undefined
        const approvalAuditId = approvalAudit?.id
        const questionCallId = event === 'user-questions/request'
          ? (request as AskUserQuestionRequestEvent).wait?.callId
          : undefined
        const native = approvalAuditId !== undefined
          ? { kind: 'approval' as const, id: approvalAuditId }
          : questionCallId !== undefined ? { kind: 'question' as const, id: questionCallId } : undefined
        const question = questionCallId === undefined ? undefined : ctx.get('userQuestions')?.captureForwardedQuestion(request)
        // Never use an identity asserted by a forwarded caller as admission.
        // A native service must attest the exact live invocation and the agent
        // registry must independently still contain this root.
        const session = native === undefined ? undefined : agent.session
        const rootCursor = (): number | undefined => {
          const agents = ctx.get('agents')
          return session !== undefined && agent.session === session && agents?.get(agent.id) === agent
            && agents.roots().includes(agent) ? Number(session.seq) : undefined
        }
        const approvalRequest = request as ApprovalRequest
        const hostInteraction: TypertHostInteraction | undefined =
          approvalAudit !== undefined && approvalAudit.operationScope !== undefined
            && session !== undefined && approvalRequest.callId !== undefined
            && approvalRequest.displayReason === undefined
            ? { kind: 'approval', id: approvalAudit.id, sessionId: session.id,
                cursor: () => approvalAudit.current() ? rootCursor() : undefined,
                approvalScope: approvalAudit.operationScope,
                accepts: value => value === 'allowed-once' || value === 'rejected' }
            : question !== undefined && questionCallId !== undefined && session !== undefined
              ? { kind: 'question', id: questionCallId, sessionId: session.id,
                  cursor: () => question.current() ? rootCursor() : undefined, accepts: question.accepts }
              : undefined
        return forwardWaterfall(
          queue,
          event,
          request,
          { value: agent.ctx, subject: agent, agentId: agent.id,
            ...(approvalAuditId === undefined ? {} : { approvalAuditId }) },
          next,
          native === undefined ? undefined : winner => {
            try {
              ctx.emit('api-remotes/owner-interaction-selected', { agent, native, winner })
            } catch (_error: unknown) {
              // A failed observation must not change an already selected result.
              ctx.logger.warn('api-remotes: owner selection observer failed')
            }
          },
          hostInteraction,
          native === undefined ? undefined : winner => {
            try {
              ctx.emit('api-remotes/mediated-interaction-selected', { agent, native, winner })
            } catch (_error: unknown) {
              ctx.logger.warn('api-remotes: mediation selection observer failed')
            }
          },
        )
      }) as never)
    })
    return queue.iterate(signal, () => {
      for (const dispose of disposers) dispose()
    })
  }
}

/** One pull-driven queue bridging synchronous Cordis listeners to an AsyncIterable. */
class RemoteEventQueue {
  private readonly buffer = new Deque<TypertRemoteEventDispatch>()
  private waiter: (() => void) | undefined
  private done = false

  push(frame: TypertRemoteEventDispatch): boolean {
    if (this.done) return false
    this.buffer.pushBack(frame)
    this.waiter?.()
    return true
  }

  private end(reason: unknown): void {
    if (this.done) return
    this.done = true
    while (this.buffer.size > 0) {
      const dispatch = this.buffer.popFront() as TypertRemoteEventDispatch
      if ('context' in dispatch) dispatch.reject(reason)
    }
    this.waiter?.()
  }

  async *iterate(signal: AbortSignal, cleanup: () => void): AsyncGenerator<TypertRemoteEventDispatch> {
    const abort = (): void => { this.end(remoteEventSourceEndReason(signal)) }
    signal.addEventListener('abort', abort, { once: true })
    try {
      while (true) {
        if (this.done || signal.aborted) return
        while (this.buffer.size > 0) yield this.buffer.popFront() as TypertRemoteEventDispatch
        await new Promise<void>((resolve) => { this.waiter = resolve })
        this.waiter = undefined
      }
    } finally {
      signal.removeEventListener('abort', abort)
      this.end(remoteEventSourceEndReason(signal))
      cleanup()
    }
  }
}

/**
 * Normalize an event-source shutdown for pending Host waterfalls.
 * @param signal - source lifetime whose reason wins after cancellation.
 * @returns the cancellation reason or an unexpected-end failure.
 */
function remoteEventSourceEndReason(signal: AbortSignal): unknown {
  if (signal.aborted) return signal.reason
  return new Error('api-remotes: forwarded Remote event source ended')
}

/** Bridge one Cordis waterfall listener through the Gateway-owned pending event. */
function forwardWaterfall(
  queue: RemoteEventQueue,
  event: string,
  request: object,
  context: TypertRemoteEventInvocation['context'],
  next: () => unknown,
  onSelected?: (selection: TypertRemoteOwnerSelection) => void,
  hostInteraction?: TypertHostInteraction,
  onMediated?: (selection: TypertMediatedSelection) => void,
): Promise<unknown> {
  const settled = Promise.withResolvers<unknown>()
  const dispatch: TypertRemoteEventInvocation = {
    event,
    request,
    context,
    ...(onSelected === undefined ? {} : { captureOwnerSelection: true as const }),
    ...(hostInteraction === undefined ? {} : { hostInteraction }),
    resolve: (outcome: TypertRemoteEventOutcome) => {
      if (outcome.kind === 'result') {
        settled.resolve(outcome.value)
        if (outcome.ownerSelection !== undefined) onSelected?.(outcome.ownerSelection)
        if (outcome.mediatedSelection !== undefined) onMediated?.(outcome.mediatedSelection)
        return
      }
      void Promise.resolve().then(next).then(settled.resolve, settled.reject)
    },
    reject: settled.reject,
  }
  if (!queue.push(dispatch)) void Promise.resolve().then(next).then(settled.resolve, settled.reject)
  return settled.promise
}

/** Reject an allowlisted event whose runtime arguments are not lossless JSON data. */
function assertJsonArgs(event: string, args: readonly unknown[]): JsonValue[] {
  for (const [index, arg] of args.entries()) {
    if (!isJsonValue(arg)) {
      throw new Error(`forwarded host event "${event}" argument ${String(index)} is not lossless JSON data`)
    }
  }
  return args as JsonValue[]
}
