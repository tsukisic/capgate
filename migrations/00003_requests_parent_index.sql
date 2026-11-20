-- +goose Up
-- 请求详情按父请求读取直接子请求，并按开始时间、ID 排序。
CREATE INDEX ON gw.requests (parent_request_id, started_at, id) WHERE parent_request_id IS NOT NULL;
