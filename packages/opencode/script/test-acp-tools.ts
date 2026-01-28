#!/usr/bin/env bun
/**
 * ACP Question Tool 测试脚本
 */

import { Server } from "../src/server/server"
import { createOpencodeClient } from "@opencode-ai/sdk/v2"
import { ACP } from "../src/acp/agent"
import { AgentSideConnection, ndJsonStream } from "@agentclientprotocol/sdk"
import { Instance } from "../src/project/instance"
import { Log } from "../src/util/log"

// 格式化 JSON，截断过长内容
function formatMsg(obj: any, maxLen = 200): string {
  const str = JSON.stringify(obj)
  if (str.length <= maxLen) return str
  return str.slice(0, maxLen) + "..."
}

async function main() {
  const projectDir = "/Users/caiqj/project/company/new"
  
  // 关闭 INFO 级别日志，只显示 WARN 和 ERROR
  await Log.init({ print: true, level: "WARN" })
  
  await Instance.provide({
    directory: projectDir,
    fn: async () => {
      const server = Server.listen({ hostname: "127.0.0.1", port: 0 })
      const serverUrl = `http://${server.hostname}:${server.port}`
      console.log(`\n🚀 Server started: ${serverUrl}\n`)

      const sdk = createOpencodeClient({ baseUrl: serverUrl })
      const agentFactory = await ACP.init({ sdk })

      const serverToClient: string[] = []
      let serverInputController: ReadableStreamDefaultController<Uint8Array> | null = null

      const serverOutput = new WritableStream<Uint8Array>({
        write(chunk) {
          serverToClient.push(new TextDecoder().decode(chunk))
        },
      })

      const serverInput = new ReadableStream<Uint8Array>({
        start(controller) {
          serverInputController = controller
        },
      })

      const sendToServer = (method: string, data: string) => {
        console.log(`  ➡️  ${method}`)
        serverInputController?.enqueue(new TextEncoder().encode(data + "\n"))
      }

      const serverStream = ndJsonStream(serverOutput, serverInput)
      new AgentSideConnection((conn) => agentFactory.create(conn, { sdk }), serverStream)

      await new Promise((r) => setTimeout(r, 100))

      let requestId = 0
      const pendingRequests = new Map<number, { resolve: Function; reject: Function }>()
      let isAgentResponding = false
      let processingComplete = false
      let onProcessingComplete: (() => void) | null = null
      let lastActivityTime = Date.now()


      // 消息处理循环
      const processMessages = async () => {
        while (true) {
          await new Promise((r) => setTimeout(r, 10))
          while (serverToClient.length > 0) {
            const lines = serverToClient.shift()!.split("\n").filter((l) => l.trim())
            for (const line of lines) {
              try {
                const msg = JSON.parse(line)

                // 响应消息
                if (msg.id !== undefined && !msg.method) {
                  const pending = pendingRequests.get(msg.id)
                  if (pending) {
                    pendingRequests.delete(msg.id)
                    if (msg.error) {
                      console.log(`  ⬅️  Response ERROR: ${msg.error.message}`)
                      pending.reject(msg.error)
                    } else {
                      console.log(`  ⬅️  Response OK`)
                      pending.resolve(msg.result)
                    }
                  }
                }
                // session/request_permission
                else if (msg.method === "session/request_permission") {
                  const rawInput = msg.params?.toolCall?.rawInput || {}
                  const metaQuestions = msg.params?._meta?.askUserQuestion?.questions as Array<{
                    question: string
                    header?: string
                    options: Array<{ label: string; description?: string }>
                    multiSelect: boolean
                  }> | undefined
                  
                  // 新格式：rawInput.questions 或 _meta.askUserQuestion.questions
                  const questions = rawInput.questions || metaQuestions
                  
                  if (questions && Array.isArray(questions) && questions.length > 0) {
                    isAgentResponding = false
                    console.log(`\n  ❓ Received ${questions.length} questions at once:`)
                    
                    // 为所有问题生成答案
                    const allAnswers: Record<string, string[]> = {}
                    for (let i = 0; i < questions.length; i++) {
                      const q = questions[i]
                      const key = q.header ? `${q.header}: ${q.question}` : q.question
                      const opts = (q.options || []).map((o: any) => o.label)
                      const answer = opts[0] || "default"
                      allAnswers[key] = [answer]
                      
                      console.log(`     [${i + 1}] "${key}"`)
                      console.log(`         Options: [${opts.join(", ")}]`)
                      console.log(`         ✅ Answer: "${answer}"`)
                    }
                    
                    console.log(`\n  📦 Sending all answers at once:`)
                    console.log(`     ${JSON.stringify(allAnswers, null, 2)}`)
                    
                    // 一次性响应所有答案
                    sendToServer("answer", JSON.stringify({
                      jsonrpc: "2.0",
                      id: msg.id,
                      result: {
                        outcome: { outcome: "selected" },
                        _meta: {
                          answers: allAnswers,
                        },
                      },
                    }))
                  } else {
                    console.log(`  🔐 Permission: ${msg.params?.toolCall?.title} → auto-approve`)
                    sendToServer("approve", JSON.stringify({
                      jsonrpc: "2.0",
                      id: msg.id,
                      result: { outcome: { outcome: "selected", optionId: "once" } },
                    }))
                  }
                }
                // session/update (只显示重要的)
                else if (msg.method === "session/update") {
                  lastActivityTime = Date.now()
                  const update = msg.params?.update
                  const type = update?.sessionUpdate
                  if (type === "tool_call") {
                    console.log(`  🔧 Tool call: ${update.title}`)
                  } else if (type === "tool_call_update" && update.status === "completed") {
                    console.log(`  ✅ Tool completed: ${update.title || update.toolCallId}`)
                  } else if (type === "text") {
                    // 打印 agent 的文本回复
                    if (update.delta) {
                      if (!isAgentResponding) {
                        isAgentResponding = true
                        console.log("\n  🤖 Agent:")
                      }
                      process.stdout.write(update.delta)
                      lastActivityTime = Date.now()
                    }
                  } else if (type === "agent_message_chunk") {
                    // ACP 协议中的 agent 消息块
                    if (update.content?.text) {
                      if (!isAgentResponding) {
                        isAgentResponding = true
                        console.log("\n  🤖 Agent:")
                      }
                      process.stdout.write(update.content.text)
                      lastActivityTime = Date.now()
                    }
                  } else if (type === "turn_complete" || type === "session_complete") {
                    // 处理完成信号
                    processingComplete = true
                    if (onProcessingComplete) onProcessingComplete()
                  }
                }
              } catch {}
            }
          }
        }
      }
      processMessages()

      const request = async (method: string, params: any): Promise<any> => {
        const id = ++requestId
        sendToServer(method, JSON.stringify({ jsonrpc: "2.0", id, method, params }))
        return new Promise((resolve, reject) => {
          pendingRequests.set(id, { resolve, reject })
        })
      }

      // === 测试流程 ===
      console.log("━━━ Step 1: Initialize ━━━")
      await request("initialize", { protocolVersion: 1, clientCapabilities: {} })

      console.log("\n━━━ Step 2: Create Session ━━━")
      const session = await request("session/new", { cwd: projectDir, mcpServers: [] })
      console.log(`  📁 Session: ${session.sessionId}`)

      console.log("\n━━━ Step 3: Prompt (trigger question tool) ━━━")
      const prompt = "Use the question tool to ask me 3 questions"
      console.log(`  💬 "${prompt}"`)
      
      // 发送 prompt（立即返回，不等待处理完成）
      const result = await request("session/prompt", {
        sessionId: session.sessionId,
        prompt: [{ type: "text", text: prompt }],
      })
      console.log(`  📤 Prompt sent (stopReason: ${result.stopReason})`)

      // 等待处理完成（基于活动超时或显式完成信号）
      console.log("  ⏳ Waiting for agent to finish...")
      await new Promise<void>((resolve) => {
        onProcessingComplete = resolve
        
        // 检查活动超时（如果 3 秒没有新活动，认为完成）
        const checkIdle = setInterval(() => {
          const idleTime = Date.now() - lastActivityTime
          if (processingComplete || idleTime > 3000) {
            clearInterval(checkIdle)
            resolve()
          }
        }, 500)
        
        // 最大等待 60 秒
        setTimeout(() => {
          clearInterval(checkIdle)
          resolve()
        }, 60000)
      })

      console.log(`\n\n━━━ Result ━━━`)
      console.log("✅ Test completed!\n")
      
      process.exit(0)
    },
  })
}

main().catch((e) => {
  console.error("\n❌ Error:", e)
  process.exit(1)
})
