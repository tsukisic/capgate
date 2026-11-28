export type RequestStatus =
  | "admitting"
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
  reject_reason: string | null;
  input_tokens: number | null;
  cached_tokens: number | null;
  reasoning_tokens: number | null;
  output_tokens: number | null;
  cost: number | null;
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
  const response = await authorizedFetch("/admin/" + path, { signal });
  if (!response.ok) throw new Error("请求失败（" + response.status + "）");
  return response.json();
}

async function authorizedFetch(path: string, options: RequestInit) {
  const token = localStorage.getItem("gateway-token");
  const headers = new Headers(options.headers);
  if (token) headers.set("Authorization", "Bearer " + token);
  const response = await fetch(path, { ...options, headers });
  if (response.status === 401) {
    localStorage.removeItem("gateway-token");
    throw new Unauthorized();
  }
  return response;
}

export type JobState = "pending" | "running" | "done" | "failed" | "unknown";

export interface KBDocument {
  path: string;
  title: string;
  tags: string[];
  updated_at: string;
  chunk_count: number;
  active_version_status: string;
  active_version_seq: number | null;
  latest_job_state: JobState;
  latest_version_seq: number | null;
}

export interface KBDirectory {
  directories: string[];
  documents: KBDocument[];
}

export interface KBUpload {
  job_id: string;
}

export interface KBJob extends KBUpload {
  state: JobState;
  error: string;
  version_seq: number;
}

export interface KBPreview {
  chunks: {
    uri: string;
    heading_path: string;
    text: string;
    page_start: number | null;
    page_end: number | null;
  }[];
  next_chunk: number | null;
}

const kbDocuments = "/api/kb/documents";
const documentURL = (path: string) =>
  kbDocuments + "/" + path.split("/").map(encodeURIComponent).join("/");

async function sendKB<T>(path: string, options: RequestInit): Promise<T> {
  const response = await authorizedFetch(path, options);
  if (!response.ok) {
    const body = await response.json().catch(() => null);
    throw new Error(body?.error ?? "请求失败（" + response.status + "）");
  }
  return (response.status === 204 ? undefined : await response.json()) as T;
}

export const kb = {
  list(prefix: string, signal: AbortSignal) {
    return sendKB<KBDirectory>(kbDocuments + "?" + new URLSearchParams({ prefix }), { signal });
  },
  upload(path: string, file: File, tags: string[], signal: AbortSignal) {
    const body = new FormData();
    body.set("path", path);
    body.set("file", file);
    tags.forEach((tag) => body.append("tags", tag));
    return sendKB<KBUpload>(kbDocuments, { method: "POST", body, signal });
  },
  job(id: string, signal: AbortSignal) {
    return sendKB<KBJob>("/api/kb/jobs/" + encodeURIComponent(id), { signal });
  },
  preview(path: string, from: number, signal: AbortSignal) {
    return sendKB<KBPreview>(documentURL(path) + "?from_chunk=" + from, { signal });
  },
  updateTags(path: string, tags: string[], signal: AbortSignal) {
    return sendKB<void>(documentURL(path), {
      method: "PATCH",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ tags }),
      signal,
    });
  },
  delete(path: string, signal: AbortSignal) {
    return sendKB<void>(documentURL(path), { method: "DELETE", signal });
  },
};
