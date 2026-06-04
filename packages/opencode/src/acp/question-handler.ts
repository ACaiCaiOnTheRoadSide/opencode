import type { AgentSideConnection, PermissionOption, RequestPermissionResponse } from "@agentclientprotocol/sdk"
import * as Log from "@opencode-ai/core/util/log"
import type { Event, OpencodeClient, QuestionInfo } from "@opencode-ai/sdk/v2"
import { Effect } from "effect"
import type { ACPSession } from "./session"

const log = Log.create({ service: "acp-question" })

type QuestionAskedEvent = Extract<Event, { type: "question.asked" }>
type Connection = Partial<Pick<AgentSideConnection, "requestPermission" | "sessionUpdate">>

// Flat optionId encoding: each option in each question becomes
// `q{questionIdx}_opt{optionIdx}`, plus an optional `q{questionIdx}_other:<text>`
// for custom answers. Multi-select replies arrive as a comma-separated list.
function buildPermissionOptions(questions: QuestionInfo[]): PermissionOption[] {
  const options: PermissionOption[] = []
  questions.forEach((question, qIdx) => {
    question.options.forEach((option, optIdx) => {
      options.push({
        optionId: `q${qIdx}_opt${optIdx}`,
        kind: "allow_once",
        name: `${question.header}: ${option.label}`,
      })
    })
    if (question.custom !== false) {
      options.push({
        optionId: `q${qIdx}_other`,
        kind: "allow_once",
        name: `${question.header}: Other`,
      })
    }
  })
  options.push({ optionId: "cancel", kind: "reject_once", name: "Cancel" })
  return options
}

function parseAnswerByMeta(result: RequestPermissionResponse, questions: QuestionInfo[]): string[][] | undefined {
  // The ACP client can opt to include a structured `_meta.answers` object that
  // maps either "<header>: <question>" or just "<question>" to a list of
  // selected labels. A bare string value is accepted as a single-selection
  // shorthand — the MonkeyCode executor passes the frontend's raw answers JSON
  // through verbatim and single-choice replies arrive as strings rather than
  // one-element arrays.
  const meta = (result as unknown as { _meta?: { answers?: Record<string, string | ReadonlyArray<string>> } })._meta
  if (!meta?.answers) return undefined
  const answers: string[][] = []
  questions.forEach((q) => {
    const a = meta.answers![`${q.header}: ${q.question}`] ?? meta.answers![q.question]
    if (Array.isArray(a)) answers.push([...a])
    else if (typeof a === "string") answers.push([a])
    else answers.push([])
  })
  return answers
}

function parseAnswerByOptionId(optionId: string, questions: QuestionInfo[]): string[][] {
  // Multiple selections are comma-separated. Each token matches
  // q<idx>_opt<idx> or q<idx>_other:<text>.
  const answers: string[][] = questions.map(() => [])
  const tokenRegex = /^q(\d+)_(opt(\d+)|other(?::(.*))?)$/
  for (const token of optionId.split(",")) {
    const m = tokenRegex.exec(token.trim())
    if (!m) continue
    const qIdx = parseInt(m[1], 10)
    if (qIdx >= questions.length) continue
    if (m[3] !== undefined) {
      const optIdx = parseInt(m[3], 10)
      const label = questions[qIdx].options[optIdx]?.label
      if (label) answers[qIdx].push(label)
    } else {
      const customText = m[4] ?? ""
      answers[qIdx].push(customText)
    }
  }
  return answers
}

export class Handler {
  private readonly queues = new Map<string, Promise<void>>()

  constructor(
    private readonly input: {
      sdk: OpencodeClient
      connection: Connection
      session: ACPSession.Interface
    },
  ) {}

  handle(event: QuestionAskedEvent) {
    const question = event.properties
    const previous = this.queues.get(question.sessionID) ?? Promise.resolve()
    const next = previous
      .then(() => this.process(event))
      .catch((error: unknown) => {
        log.error("failed to handle question", { error, requestID: question.id })
      })
      .finally(() => {
        if (this.queues.get(question.sessionID) === next) {
          this.queues.delete(question.sessionID)
        }
      })
    this.queues.set(question.sessionID, next)
  }

  private async process(event: QuestionAskedEvent) {
    const question = event.properties
    const session = await Effect.runPromise(this.input.session.tryGet(question.sessionID))
    if (!session) return
    if (!this.input.connection.requestPermission) {
      log.error("ACP connection cannot request permission for question", { requestID: question.id })
      await this.reject(question.id)
      return
    }

    const result = await this.input.connection
      .requestPermission({
        sessionId: question.sessionID,
        toolCall: {
          toolCallId: question.tool?.callID ?? question.id,
          status: "pending",
          title: "User question",
          kind: "other",
          rawInput: { questions: question.questions },
          locations: [],
          _meta: {
            askUserQuestion: { questions: question.questions },
          },
        } as any,
        options: buildPermissionOptions([...question.questions]),
      })
      .catch(async (error: unknown) => {
        log.error("failed to request permission for question", { error, requestID: question.id })
        await this.failTool(question, session.cwd, "Question failed: requestPermission rejected")
        await this.reject(question.id)
        return undefined
      })

    if (!result) return
    if (result.outcome.outcome !== "selected" || result.outcome.optionId === "cancel") {
      await this.failTool(question, session.cwd, "Question cancelled")
      await this.reject(question.id)
      return
    }

    let answers = parseAnswerByMeta(result, [...question.questions])
    if (!answers) answers = parseAnswerByOptionId(result.outcome.optionId, [...question.questions])

    await this.reply(question.id, answers)
  }

  private async reply(requestID: string, answers: string[][]) {
    await this.input.sdk.question
      .reply({
        requestID,
        answers,
      })
      .catch((error: unknown) => log.error("question.reply failed", { error, requestID }))
  }

  private async reject(requestID: string) {
    await this.input.sdk.question
      .reject({
        requestID,
      })
      .catch((error: unknown) => log.error("question.reject failed", { error, requestID }))
  }

  private async failTool(question: QuestionAskedEvent["properties"], _directory: string, text: string) {
    if (!question.tool || !this.input.connection.sessionUpdate) return
    await this.input.connection
      .sessionUpdate({
        sessionId: question.sessionID,
        update: {
          sessionUpdate: "tool_call_update",
          toolCallId: question.tool.callID,
          status: "failed",
          content: [{ type: "content", content: { type: "text", text } }],
        },
      })
      .catch((error: unknown) => log.error("question fail tool_call_update failed", { error }))
  }
}

export * as ACPQuestion from "./question-handler"
