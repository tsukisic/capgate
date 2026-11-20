export type RequestStatus =
  | "running"
  | "ok"
  | "rejected"
  | "upstream_failed"
  | "broken_after_output"
  | "client_canceled"
  | "abandoned";
export type AttemptOutcome =
  | "ok"
  | "retryable_error"
  | "fatal_error"
  | "timeout"
  | "broken_after_output"
  | "canceled";
export type UsageStatus = "reported" | "estimated" | "unknown" | null;
export interface Request {
  id: string;
  parent_request_id: string | null;
  project_id: string;
  caller_id: string;
  kind: string;
  consumer_id: string;
  client: string | null;
  trace_id: string | null;
  capability: string;
  protocol_in: string | null;
  stream: boolean;
  status: RequestStatus;
  input_tokens: number | null;
  output_tokens: number | null;
  usage_status: UsageStatus;
  first_output_ms: number | null;
  duration_ms: number | null;
  started_at: string;
  finished_at: string | null;
}
export interface Attempt {
  seq: number;
  upstream_id: string;
  upstream_model: string | null;
  protocol_out: string | null;
  outcome: AttemptOutcome;
  http_status: number | null;
  error: string | null;
  first_byte_ms: number | null;
  duration_ms: number | null;
  started_at: string;
}
export interface RequestList {
  items: Request[];
  next_cursor: string;
}
export interface RequestDetail {
  request: Request;
  attempts: Attempt[];
  children: Request[];
}
export interface Capabilities {
  upstreams: {
    id: string;
    base_url: string;
    protocol: string;
    api_key_env: string;
    max_concurrency: number;
  }[];
  capabilities: {
    name: string;
    kind: string;
    candidates: { upstream: string; model: string }[];
  }[];
}
export class Unauthorized extends Error {}
export async function get<T>(path: string, signal: AbortSignal): Promise<T> {
  const token = localStorage.getItem("gateway-token");
  const response = await fetch("/admin/" + path, {
    signal,
    headers: token ? { Authorization: "Bearer " + token } : {},
  });
  if (response.status === 401) {
    localStorage.removeItem("gateway-token");
    throw new Unauthorized();
  }
  if (!response.ok) throw new Error("请求失败（" + response.status + "）");
  return response.json();
}
