// JSON-RPC error codes following ACP/JSON-RPC spec
// See: https://www.jsonrpc.org/specification#error_object

export const ErrorCode = {
  // Standard JSON-RPC errors
  ParseError: -32700,
  InvalidRequest: -32600,
  MethodNotFound: -32601,
  InvalidParams: -32602,
  InternalError: -32603,
  // ACP-specific errors (-32000 to -32099 range)
  AuthRequired: -32000,
  ResourceNotFound: -32002,
  TaskError: -32050,
} as const

// Map OpenCode error names to JSON-RPC error codes
const ERROR_NAME_TO_CODE: Record<string, number> = {
  ParseError: ErrorCode.ParseError,
  InvalidRequest: ErrorCode.InvalidRequest,
  MethodNotFound: ErrorCode.MethodNotFound,
  InvalidParams: ErrorCode.InvalidParams,
  InternalError: ErrorCode.InternalError,
  AuthRequired: ErrorCode.AuthRequired,
  ProviderAuthError: ErrorCode.AuthRequired,
  ResourceNotFound: ErrorCode.ResourceNotFound,
  APIError: ErrorCode.TaskError,
  ContextOverflowError: ErrorCode.TaskError,
  MessageOutputLengthError: ErrorCode.TaskError,
  StructuredOutputError: ErrorCode.TaskError,
  UnknownError: ErrorCode.InternalError,
}

export function toErrorCode(name: string): number {
  return ERROR_NAME_TO_CODE[name] ?? ErrorCode.InternalError
}
