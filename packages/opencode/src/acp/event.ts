import type { AgentSideConnection } from "@agentclientprotocol/sdk"
import * as Log from "@opencode-ai/core/util/log"
import type {
  Event,
  EventMessagePartDelta,
  EventMessagePartUpdated,
  OpencodeClient,
  Part,
  SessionMessageResponse,
  ToolPart,
} from "@opencode-ai/sdk/v2"
import { Effect, Result, Schema } from "effect"
import { ACPSession } from "./session"
import { ACPPermission } from "./permission"
import { ACPQuestion } from "./question-handler"
import { UsageService } from "./usage"
import { resetSendChainFor } from "./service"
import { partsToContentChunks, type ReplayPart } from "./content"
import { Todo } from "@/session/todo"
import {
  duplicateRunningToolUpdate,
  errorToolUpdate,
  pendingToolCall,
  runningToolUpdate,
  shellOutputSnapshot,
  completedToolUpdate,
} from "./tool"

const decodeTodos = Schema.decodeUnknownResult(Schema.fromJsonString(Schema.Array(Todo.Info)))

type PlanEntryStatus = "pending" | "in_progress" | "completed"

const log = Log.create({ service: "acp-event" })

// Cap running-state tool updates so streaming tools (bash stdout, agent
// reasoning) don't flood the client with one update per chunk.
const TOOL_UPDATE_THROTTLE_MS = 1000

type Connection = Pick<AgentSideConnection, "sessionUpdate"> &
  Partial<Pick<AgentSideConnection, "requestPermission" | "writeTextFile">>
type GlobalEventEnvelope = {
  payload?: Event
}
type GlobalEventStream = {
  stream: AsyncIterable<GlobalEventEnvelope>
}

export function start(input: {
  sdk: OpencodeClient
  connection: Connection
  session: ACPSession.Interface
  usage?: UsageService.Interface
  // Defaults to true. Tests / harnesses that want every event forwarded
  // verbatim can opt out.
  throttleToolUpdates?: boolean
}) {
  const subscription = new Subscription(input)
  subscription.start()
  return subscription
}

export class Subscription {
  private readonly abort = new AbortController()
  private readonly shellSnapshots = new Map<string, string>()
  private readonly toolStarts = new Set<string>()
  // Track per-session compaction lifecycle so the same status isn't double-sent.
  private readonly compactionStatus = new Map<string, "started" | "ended">()
  // Dedup step-finish events so the same part doesn't trigger duplicate usage_updates.
  private readonly sentStepFinishParts = new Set<string>()
  // Chars already delivered per part via delta events, for post-prompt reconciliation.
  private readonly sentDeltaChars = new Map<string, number>()
  // Parts already reconciled after prompt() returned — delta handler must skip them
  // so the tail isn't double-sent if a late SSE event lands.
  private readonly reconciledParts = new Set<string>()
  // Last in-progress send timestamp per callID for throttling.
  private readonly toolCallLastSent = new Map<string, number>()
  private readonly permission: ACPPermission.Handler
  private readonly question: ACPQuestion.Handler
  private started = false

  constructor(
    private readonly input: {
      sdk: OpencodeClient
      connection: Connection
      session: ACPSession.Interface
      usage?: UsageService.Interface
      throttleToolUpdates?: boolean
    },
  ) {
    this.permission = new ACPPermission.Handler(input)
    this.question = new ACPQuestion.Handler(input)
  }

  start() {
    if (this.started) return
    this.started = true
    this.run().catch((error: unknown) => {
      if (this.abort.signal.aborted) return
      log.error("event subscription failed", { error })
    })
  }

  stop() {
    this.abort.abort()
  }

  // Drop per-session bookkeeping for a closed session so long-lived processes
  // don't accumulate dead entries across many open/close cycles. Only the
  // sessionID-keyed maps need this hook — toolCallLastSent / sentStepFinishParts
  // / toolStarts / shellSnapshots are callID/partID-keyed and already cleaned
  // up at terminal tool state (handleToolPart completed/error → clearTool +
  // cleanupToolThrottle).
  forgetSession(sessionID: string) {
    this.compactionStatus.delete(sessionID)
    resetSendChainFor(this.input.connection, sessionID)
  }

  async handle(event: Event) {
    switch (event.type) {
      case "permission.asked":
        this.permission.handle(event)
        return
      case "question.asked":
        this.question.handle(event)
        return
      case "message.updated":
        return this.handleMessageUpdated(event)
      case "message.part.updated":
        return this.handlePartUpdated(event)
      case "message.part.delta":
        return this.handlePartDelta(event)
      case "session.next.compaction.started":
        return this.sendCompactionUpdate(event.properties.sessionID, "started", event.properties.reason)
      case "session.next.compaction.ended":
        return this.sendCompactionUpdate(event.properties.sessionID, "ended")
      case "session.compacted":
        return this.sendCompactionUpdate(event.properties.sessionID, "ended")
      case "session.status":
        return this.handleSessionStatus(event)
    }
  }

  private async sendCompactionUpdate(sessionId: string, status: "started" | "ended", reason?: "auto" | "manual") {
    if (this.compactionStatus.get(sessionId) === status) return
    this.compactionStatus.set(sessionId, status)
    // ACP sessionUpdate type `compact_status` is a MonkeyCode extension — cast
    // through any since the upstream ACP SDK doesn't declare it.
    await this.input.connection.sessionUpdate({
      sessionId,
      update: {
        sessionUpdate: "compact_status",
        status,
        ...(reason ? { reason } : {}),
      } as any,
    })
  }

  private async handleMessageUpdated(event: Extract<Event, { type: "message.updated" }>) {
    const info = event.properties.info as {
      role?: string
      sessionID: string
      error?: { data?: { aborted?: boolean } }
    }
    const sessionId = info.sessionID
    // ONLY drop the queued tail when the assistant turn was aborted by the
    // user. We deliberately do NOT reset on plain new-user-message arrival
    // because that path also drops the legitimate trailing chunks of the
    // just-completed turn — users saw the previous reply truncated.
    //
    // On a normal turn end the sendChain drains naturally; the new turn's
    // chunks queue behind, the underlying ACP message-ids keep them in the
    // correct bubble on the client side.
    if (info.role === "assistant" && info.error?.data?.aborted === true) {
      resetSendChainFor(this.input.connection, sessionId)
    }
  }

  private async handleSessionStatus(event: Extract<Event, { type: "session.status" }>) {
    const status = event.properties.status
    if (status.type !== "retry") return
    // `llm_call_retry` is also a MonkeyCode extension.
    await this.input.connection.sessionUpdate({
      sessionId: event.properties.sessionID,
      update: {
        sessionUpdate: "llm_call_retry",
        status: "retrying",
        message: status.message,
        attempt: status.attempt,
        next: status.next,
        ...(status.action ? { action: status.action } : {}),
      } as any,
    })
  }

  // Called by service.ts prompt() right before invoking the SDK so stale
  // dedup state from the previous turn doesn't suppress this turn's chunks.
  resetReconciliation() {
    this.reconciledParts.clear()
    this.sentDeltaChars.clear()
    this.sentStepFinishParts.clear()
  }

  // Called by service.ts prompt() after the SDK call returns. Fetches the
  // finalized assistant message and emits any text/reasoning tail the SSE
  // delta stream didn't deliver in time — without this the client sees the
  // last reply truncated.
  async reconcileAssistantMessage(sessionId: string, directory: string) {
    const messages = await this.input.sdk.session
      .messages({ sessionID: sessionId, directory }, { throwOnError: true })
      .then((x) => x.data)
      .catch((error: unknown) => {
        log.error("failed to fetch messages for reconciliation", { error })
        return undefined
      })
    if (!messages) return

    const lastAssistant = messages.findLast((m) => m.info.role === "assistant")
    if (!lastAssistant) return

    for (const part of lastAssistant.parts) {
      if (part.type === "text" && part.text) {
        this.reconciledParts.add(part.id)
        const sent = this.sentDeltaChars.get(part.id) ?? 0
        this.sentDeltaChars.delete(part.id)
        if (sent < part.text.length) {
          await this.input.connection.sessionUpdate({
            sessionId,
            update: {
              sessionUpdate: "agent_message_chunk",
              messageId: lastAssistant.info.id,
              content: { type: "text", text: part.text.substring(sent) },
            },
          })
        }
      } else if (part.type === "reasoning" && part.text) {
        this.reconciledParts.add(part.id)
        const sent = this.sentDeltaChars.get(part.id) ?? 0
        this.sentDeltaChars.delete(part.id)
        if (sent < part.text.length) {
          await this.input.connection.sessionUpdate({
            sessionId,
            update: {
              sessionUpdate: "agent_thought_chunk",
              messageId: lastAssistant.info.id,
              content: { type: "text", text: part.text.substring(sent) },
            },
          })
        }
      }
    }
  }

  async replayMessage(message: SessionMessageResponse) {
    if (message.info.role !== "assistant" && message.info.role !== "user") return

    for (const part of message.parts) {
      await this.recordFetchedPart(message.info.sessionID, message, part)
      if (part.type === "tool") {
        await this.handleToolPart(message.info.sessionID, part)
        continue
      }
      await this.replayContentPart(message, part)
    }
  }

  private async replayContentPart(message: SessionMessageResponse, part: Part) {
    if (part.type !== "text" && part.type !== "file" && part.type !== "reasoning") return

    const sessionUpdate =
      part.type === "reasoning"
        ? "agent_thought_chunk"
        : message.info.role === "user"
          ? "user_message_chunk"
          : "agent_message_chunk"

    for (const chunk of partsToContentChunks([part as ReplayPart])) {
      await this.input.connection.sessionUpdate({
        sessionId: message.info.sessionID,
        update: {
          sessionUpdate,
          messageId: message.info.id,
          ...chunk,
        },
      })
    }
  }

  private async run() {
    while (!this.abort.signal.aborted) {
      const events = (await this.input.sdk.global.event({
        signal: this.abort.signal,
      })) as GlobalEventStream

      for await (const event of events.stream) {
        if (this.abort.signal.aborted) return
        if (!event.payload) continue
        await this.handle(event.payload).catch((error: unknown) => {
          log.error("failed to handle event", { error, type: event.payload?.type })
        })
      }
      if (!this.abort.signal.aborted) await new Promise((resolve) => setTimeout(resolve, 1000))
    }
  }

  private async handlePartUpdated(event: EventMessagePartUpdated) {
    const part = event.properties.part
    const sessionId = part.sessionID || event.properties.sessionID
    log.info("message part updated", { sessionID: sessionId, partType: part.type, partID: part.id })
    const session = await Effect.runPromise(this.input.session.tryGet(sessionId))
    if (!session) return

    await Effect.runPromise(
      this.input.session.recordPartMetadata({
        sessionId: session.id,
        messageId: part.messageID,
        partId: part.id,
        partType: part.type,
        role: part.type === "reasoning" ? "assistant" : undefined,
        ignored: part.type === "text" ? part.ignored : undefined,
        toolCallId: part.type === "tool" ? part.callID : undefined,
        metadata: "metadata" in part ? part.metadata : undefined,
      }),
    )
    if (part.type === "compaction") {
      await this.sendCompactionUpdate(session.id, "started", part.auto ? "auto" : "manual")
      return
    }
    if (part.type === "step-finish") {
      await this.handleStepFinish(session.id, session.cwd, part)
      return
    }
    if (part.type === "tool") {
      await this.handleToolPart(session.id, part)
    }
  }

  private async handleStepFinish(sessionId: string, directory: string, part: Extract<Part, { type: "step-finish" }>) {
    if (!this.input.usage) return
    if (part.reason !== "tool-calls") return
    if (this.sentStepFinishParts.has(part.id)) return
    this.sentStepFinishParts.add(part.id)
    await Effect.runPromise(
      this.input.usage.sendUpdate({
        connection: this.input.connection,
        sessionID: sessionId,
        directory,
        override: {
          used: part.tokens.input + part.tokens.cache.read,
          cost: part.cost,
        },
      }),
    ).catch((error: unknown) => log.error("step-finish usage_update failed", { error }))
  }

  private async handlePartDelta(event: EventMessagePartDelta) {
    const props = event.properties
    const session = await Effect.runPromise(this.input.session.tryGet(props.sessionID))
    if (!session) return

    const known = await Effect.runPromise(
      this.input.session.tryGetPartMetadata({
        sessionId: session.id,
        messageId: props.messageID,
        partId: props.partID,
      }),
    )
    const metadata =
      known?.role && known.partType
        ? known
        : await this.fetchPartMetadata(session.id, session.cwd, props.messageID, props.partID)
    if (metadata?.role !== "assistant") return
    // Skip late SSE chunks for parts already reconciled at prompt return.
    if (this.reconciledParts.has(props.partID)) return
    if (metadata.partType === "text" && props.field === "text" && metadata.ignored !== true) {
      await this.input.connection.sessionUpdate({
        sessionId: session.id,
        update: {
          sessionUpdate: "agent_message_chunk",
          messageId: props.messageID,
          content: {
            type: "text",
            text: props.delta,
          },
        },
      })
      this.sentDeltaChars.set(props.partID, (this.sentDeltaChars.get(props.partID) ?? 0) + props.delta.length)
      return
    }

    if (metadata.partType === "reasoning" && props.field === "text") {
      await this.input.connection.sessionUpdate({
        sessionId: session.id,
        update: {
          sessionUpdate: "agent_thought_chunk",
          messageId: props.messageID,
          content: {
            type: "text",
            text: props.delta,
          },
        },
      })
      this.sentDeltaChars.set(props.partID, (this.sentDeltaChars.get(props.partID) ?? 0) + props.delta.length)
    }
  }

  private async fetchPartMetadata(sessionId: string, cwd: string, messageId: string, partId: string) {
    const message = await this.input.sdk.session
      .message(
        {
          sessionID: sessionId,
          messageID: messageId,
          directory: cwd,
        },
        { throwOnError: true },
      )
      .then((response) => response.data)
      .catch((error: unknown) => {
        log.error("unexpected error when fetching message for delta metadata", { error, messageId, partId })
        return undefined
      })
    if (!message) return

    const part = message.parts.find((item) => item.id === partId)
    if (!part) return
    return await this.recordFetchedPart(sessionId, message, part)
  }

  private async recordFetchedPart(sessionId: string, message: SessionMessageResponse, part: Part) {
    return await Effect.runPromise(
      this.input.session.recordPartMetadata({
        sessionId,
        messageId: part.messageID,
        partId: part.id,
        partType: part.type,
        role: message.info.role,
        ignored: part.type === "text" ? part.ignored : undefined,
        toolCallId: part.type === "tool" ? part.callID : undefined,
        metadata: "metadata" in part ? part.metadata : undefined,
      }),
    )
  }

  private shouldThrottleToolUpdate(callID: string): boolean {
    if (this.input.throttleToolUpdates === false) return false
    const now = Date.now()
    const last = this.toolCallLastSent.get(callID)
    if (last !== undefined && now - last < TOOL_UPDATE_THROTTLE_MS) return true
    this.toolCallLastSent.set(callID, now)
    return false
  }

  private cleanupToolThrottle(callID: string) {
    this.toolCallLastSent.delete(callID)
  }

  private async sendPlanUpdate(sessionId: string, output: string) {
    const parsed = decodeTodos(output)
    if (!Result.isSuccess(parsed)) {
      log.error("failed to parse todo output for plan update", { error: parsed.failure })
      return
    }
    await this.input.connection.sessionUpdate({
      sessionId,
      update: {
        sessionUpdate: "plan",
        entries: parsed.success.map((todo) => ({
          priority: "medium",
          status: (todo.status === "cancelled" ? "completed" : todo.status) as PlanEntryStatus,
          content: todo.content,
        })),
      },
    })
  }

  private async handleToolPart(sessionId: string, part: ToolPart) {
    await this.toolStart(sessionId, part)

    switch (part.state.status) {
      case "pending":
        this.shellSnapshots.delete(part.callID)
        return

      case "running":
        if (this.shouldThrottleToolUpdate(part.callID)) return
        await this.runningTool(sessionId, part)
        return

      case "completed":
        this.cleanupToolThrottle(part.callID)
        this.clearTool(part.callID)
        if (part.tool === "todowrite") {
          await this.sendPlanUpdate(sessionId, part.state.output)
        }
        await this.input.connection.sessionUpdate({
          sessionId,
          update: {
            sessionUpdate: "tool_call_update",
            ...completedToolUpdate({
              toolCallId: part.callID,
              toolName: part.tool,
              state: part.state,
            }),
          },
        })
        return

      case "error":
        this.cleanupToolThrottle(part.callID)
        this.clearTool(part.callID)
        await this.input.connection.sessionUpdate({
          sessionId,
          update: {
            sessionUpdate: "tool_call_update",
            ...errorToolUpdate({
              toolCallId: part.callID,
              toolName: part.tool,
              state: part.state,
            }),
          },
        })
        return
    }
  }

  private async runningTool(sessionId: string, part: ToolPart) {
    if (part.state.status !== "running") return

    const output = part.tool === "bash" ? shellOutputSnapshot(part.state) : undefined
    if (output !== undefined) {
      if (this.shellSnapshots.get(part.callID) === output) {
        await this.input.connection.sessionUpdate({
          sessionId,
          update: {
            sessionUpdate: "tool_call_update",
            ...duplicateRunningToolUpdate({
              toolCallId: part.callID,
              toolName: part.tool,
              state: part.state,
            }),
          },
        })
        return
      }
      this.shellSnapshots.set(part.callID, output)
    }

    await this.input.connection.sessionUpdate({
      sessionId,
      update: {
        sessionUpdate: "tool_call_update",
        ...runningToolUpdate({
          toolCallId: part.callID,
          toolName: part.tool,
          state: part.state,
          output,
        }),
      },
    })
  }

  private async toolStart(sessionId: string, part: ToolPart) {
    if (this.toolStarts.has(part.callID)) return
    this.toolStarts.add(part.callID)
    await this.input.connection.sessionUpdate({
      sessionId,
      update: {
        sessionUpdate: "tool_call",
        ...pendingToolCall({
          toolCallId: part.callID,
          toolName: part.tool,
        }),
      },
    })
  }

  private clearTool(toolCallId: string) {
    this.toolStarts.delete(toolCallId)
    this.shellSnapshots.delete(toolCallId)
  }
}

export * as ACPEvent from "./event"
