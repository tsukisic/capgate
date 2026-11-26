-- +goose Up
-- v1.3 旁路观测摘要表：请求结束时由网关最佳努力单次写入，写失败只记日志不阻塞业务。
-- 只保存元数据、结构化引用句柄、交付区间、检索漏斗与 query_hash；不保存提示词、回答正文与工具完整参数。
CREATE TABLE gw.request_observations (
    request_id text PRIMARY KEY REFERENCES gw.requests(id),
    kind       text NOT NULL, -- llm_turn | kb_search | kb_tool
    payload    jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

-- 内置默认套餐补齐 v1.3 的入库任务查询能力。
UPDATE gw.plans
SET capabilities = capabilities || '{"get_job_status":{}}'::jsonb
WHERE id = 'default' AND project_id = 'default';
