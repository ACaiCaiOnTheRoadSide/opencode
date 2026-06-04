import {
  RequestError,
  type Agent as ACPAgent,
  type AgentSideConnection,
  type AuthenticateRequest,
  type CancelNotification,
  type CloseSessionRequest,
  type ForkSessionRequest,
  type InitializeRequest,
  type ListSessionsRequest,
  type LoadSessionRequest,
  type NewSessionRequest,
  type PromptRequest,
  type ResumeSessionRequest,
  type SetSessionConfigOptionRequest,
  type SetSessionModelRequest,
  type SetSessionModeRequest,
} from "@agentclientprotocol/sdk"
import { Effect } from "effect"
import type { OpencodeClient } from "@opencode-ai/sdk/v2"
import * as ACPError from "./error"
import * as ACPService from "./service"

// Re-export the per-tool kind/location helpers from acp/tool so external
// consumers (notably tool/task.ts's subagent event forwarder) can keep the
// flat `ACP.toToolKind(...)` / `ACP.toLocations(...)` call style.
export { toToolKind, toLocations } from "./tool"

// Module-level registry of all live Agent instances so external code (e.g. the
// Task tool which forwards subagent tool events) can look up the Agent that
// owns a given parent sessionID without going through Effect runtime.
const agents = new Set<Agent>()

export function init({ sdk: _sdk }: { sdk: OpencodeClient }) {
  return {
    create: (connection: AgentSideConnection) => {
      const agent = new Agent(ACPService.make({ sdk: _sdk, connection }))
      agents.add(agent)
      return agent
    },
    remove: (agent: Agent) => {
      agents.delete(agent)
    },
  }
}

export function getAgentForSession(sessionID: string): Agent | undefined {
  for (const agent of agents) {
    if (agent.hasSession(sessionID)) return agent
  }
  return undefined
}

export class Agent implements ACPAgent {
  // Sessions this Agent has created or loaded. Updated synchronously alongside
  // the underlying service calls so getAgentForSession() is sync-safe.
  private readonly sessionIDs = new Set<string>()

  constructor(private readonly service: ACPService.Interface) {}

  hasSession(sessionID: string): boolean {
    return this.sessionIDs.has(sessionID)
  }

  async sendSessionUpdate(params: Parameters<AgentSideConnection["sessionUpdate"]>[0]) {
    return this.service.sendSessionUpdate(params)
  }

  initialize(params: InitializeRequest) {
    return run(this.service.initialize(params))
  }

  authenticate(params: AuthenticateRequest) {
    return run(this.service.authenticate(params))
  }

  async newSession(params: NewSessionRequest) {
    const response = await run(this.service.newSession(params))
    this.sessionIDs.add(response.sessionId)
    return response
  }

  async loadSession(params: LoadSessionRequest) {
    const response = await run(this.service.loadSession(params))
    this.sessionIDs.add(params.sessionId)
    return response
  }

  listSessions(params: ListSessionsRequest) {
    return run(this.service.listSessions(params))
  }

  async resumeSession(params: ResumeSessionRequest) {
    const response = await run(this.service.resumeSession(params))
    this.sessionIDs.add(params.sessionId)
    return response
  }

  async closeSession(params: CloseSessionRequest) {
    const response = await run(this.service.closeSession(params))
    this.sessionIDs.delete(params.sessionId)
    return response
  }

  async unstable_forkSession(params: ForkSessionRequest) {
    const response = await run(this.service.forkSession(params))
    this.sessionIDs.add(response.sessionId)
    return response
  }

  setSessionConfigOption(params: SetSessionConfigOptionRequest) {
    return run(this.service.setSessionConfigOption(params))
  }

  setSessionMode(params: SetSessionModeRequest) {
    return run(this.service.setSessionMode(params))
  }

  unstable_setSessionModel(params: SetSessionModelRequest) {
    return run(this.service.setSessionModel(params))
  }

  prompt(params: PromptRequest) {
    return run(this.service.prompt(params))
  }

  cancel(params: CancelNotification) {
    return run(this.service.cancel(params))
  }
}

function run<A>(effect: Effect.Effect<A, ACPService.Error>) {
  return Effect.runPromise(effect.pipe(Effect.mapError(ACPError.toRequestError))).catch((defect: unknown) => {
    if (defect instanceof RequestError) throw defect
    throw ACPError.toRequestError(ACPError.fromUnknownDefect(defect))
  })
}

export * as ACP from "./agent"
