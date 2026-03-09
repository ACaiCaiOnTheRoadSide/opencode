import { Effect } from "effect"
import { runtime } from "@/effect/runtime"
import * as S from "./service"
import { QuestionID } from "./schema"
import type { SessionID, MessageID } from "@/session/schema"
import { Identifier } from "@/id/id"
import { Bus } from "@/bus"
import { Log } from "@/util/log"

const log = Log.create({ service: "question" })

interface PendingEntry {
  info: S.Request
  resolve: (value: S.Answer[]) => void
  reject: (reason: any) => void
}

const _state = { pending: {} as Record<string, PendingEntry> }
function state() {
  return Promise.resolve(_state)
}

function runPromise<A, E>(f: (service: S.QuestionService.Service) => Effect.Effect<A, E>) {
  return runtime.runPromise(S.QuestionService.use(f))
}

export namespace Question {
  export const Option = S.Option
  export type Option = S.Option
  export const Info = S.Info
  export type Info = S.Info
  export const Request = S.Request
  export type Request = S.Request
  export const Answer = S.Answer
  export type Answer = S.Answer
  export const Reply = S.Reply
  export type Reply = S.Reply
  export const Event = S.Event
  export const RejectedError = S.RejectedError

  export async function ask(input: {
    sessionID: SessionID
    questions: Info[]
    tool?: { messageID: MessageID; callID: string }
    defer?: boolean
  }): Promise<{ id: string; promise: Promise<Answer[]> }> {
    const s = await state()
    const id = Identifier.ascending("question")

    log.info("asking", { id, questions: input.questions.length, defer: input.defer })

    const promise = new Promise<Answer[]>((resolve, reject) => {
      const info: Request = {
        id: QuestionID.make(id),
        sessionID: input.sessionID,
        questions: input.questions,
        tool: input.tool,
      }
      s.pending[id] = {
        info,
        resolve,
        reject,
      }
      if (!input.defer) {
        Bus.publish(Event.Asked, info)
      }
    })
    return { id, promise }
  }

  export async function publish(requestID: string): Promise<void> {
    const s = await state()
    const existing = s.pending[requestID]
    if (existing) {
      log.info("publishing deferred question", { requestID })
      Bus.publish(Event.Asked, existing.info)
    }
  }

  export async function reply(input: { requestID: QuestionID; answers: Answer[] }): Promise<void> {
    return runPromise((service) => service.reply(input))
  }

  export async function reject(requestID: QuestionID): Promise<void> {
    return runPromise((service) => service.reject(requestID))
  }

  export async function list(): Promise<Request[]> {
    return runPromise((service) => service.list())
  }
}

