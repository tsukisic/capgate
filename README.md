# CapGate

用 Go 写的多租户分布式 AI 能力网关。Agent 循环留在客户端，循环要调用的、有成本的能力挂在网关后面：模型经 OpenAI Chat Completions 与 Responses 两种协议入口调用，可同协议透传或经统一 IR 跨协议转换；向量与重排模型经 `/v1/embeddings` 与 `/v1/rerank` 接入；知识库工具与无状态远程 Streamable HTTP MCP 上游工具统一经 `/mcp`（支持按需懒加载与按次计费）暴露，知识库文档管理经 `/api/kb/*` 暴露。

系统统一运行在多租户与异步结算架构下：外部请求经 API Key 鉴权与套餐能力校验，管理面通过独立 `admin_token_env` 访问 `/admin/*` JSON API；网关与 Python 知识库之间采用单跳 EdDSA 委托令牌与全 RPC 显式文档 ACL 隔离。生产入口统一启用 Redis 原子准入与两级水位缓存、Outbox + Kafka 异步批量结算、只读 SQL 核账（`GET /admin/reconcile`）与统一的基础/双实例 Compose 拓扑。

## 文档

- [目标设计](docs/DESIGN.md)：核心抽象、协议层、身份与权益、能力层、数据模型与演进规则。
- [MVP 与演进路线](docs/MVP.md)：能力边界、预留接缝与各版本演进范围。
- [协作约定](AGENTS.md)：文档维护规则、提交与 PR 约定。

## 运行

安装 Docker Compose v2.24.0 或更新版本。先生成本地多租户密钥与 Ed25519 委托密钥对写入 `deploy/.env`（并按需补充上游密钥如 `COMMANDCODE_API_KEY`）；使用示例配置入库时，在宿主机 `18080` 端口提供 OpenAI 兼容的 `BAAI/bge-m3` 与 `BAAI/bge-reranker-v2-m3` 服务，或挂载配置指向可达地址。

```bash
sh scripts/dev-env.sh > deploy/.env
docker compose -f deploy/docker-compose.yml up --build
curl -i localhost:8080/healthz
curl -i localhost:8080/readyz
docker compose -f deploy/docker-compose.yml exec kb python -m kb_service.healthcheck
docker compose -f deploy/docker-compose.yml exec postgres psql -U capgate -d capgate -c 'table capgate.projects'
```

Compose 等待 ParadeDB（PG 17）、Redis（`--maxmemory-policy noeviction`）与单节点 KRaft Kafka（`apache/kafka:3.9.1`，默认 3 分区）健康，依次执行 `capgate` 与 `kb` 迁移，再启动 `kb`、`worker`（启动自动建 topic、运行 `Relay`/`Settler`/`Rollup`/`Sweep` 并通过 `/app/worker -healthcheck-url=http://127.0.0.1:8081/readyz` 做就绪检查）与单实例网关 `capgate`。数据库保存在 `pgdata` 卷中，知识库原文件目录挂载 `kbdata` 卷，Kafka KRaft 日志（`/var/lib/kafka/data`）挂载 `kafkadata` 卷。网关经 Compose 网络连接 `kb:50051`，知识库 gRPC 端口只在该网络内监听。容器内默认使用镜像附带的 [config.example.yaml](config.example.yaml) 与 [providers.example.yaml](providers.example.yaml)，运行配置与渠道目录可分别挂载到 `/app/config.yaml` 与 `/app/providers.yaml`。网关与知识库就绪后，使用 `CAPGATE_ADMIN_TOKEN` 调用 `/admin` 创建项目、套餐、消费者并签发 API Key 与文档授权；支持经 `POST /api/kb/documents` 上传 Markdown、纯文本、HTML 或带文字层的 PDF，或经 MCP `save_knowledge` 写入 Markdown 笔记。

### 双实例分布式运行（Compose 覆盖：capgate-a + capgate-b + Nginx）

需要验证多实例共享准入、水位广播与负载均衡排空时，将 [deploy/docker-compose.distributed.yml](deploy/docker-compose.distributed.yml) 作为覆盖文件叠加在基础 [deploy/docker-compose.yml](deploy/docker-compose.yml) 之上（先按上述步骤准备好 `deploy/.env`）。覆盖文件停用单实例 `capgate` 入口，改为启动 `capgate-a`/`capgate-b`（注入 `CAPGATE_INSTANCE_ID`）与 `nginx`（关闭流式缓冲、通过 `/app/capgate -healthcheck-url=http://127.0.0.1:8080/readyz` 就绪探针摘除），并将 `kb` 回调地址指向 `http://nginx:8080`，复用 `pgdata`/`kbdata`/`kafkadata` 卷且无宿主端口冲突：

```bash
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.distributed.yml up --build -d
curl -i http://127.0.0.1:8080/nginx-health
curl -i http://127.0.0.1:8080/readyz
curl -i -H "Authorization: Bearer $CAPGATE_ADMIN_TOKEN" http://127.0.0.1:8080/admin/reconcile
```

可选环境变量：`CAPGATE_CONFIG_PATH` 覆盖挂载到 `/app/config.yaml` 的运行配置文件路径，`CAPGATE_PROVIDERS_PATH` 覆盖挂载到 `/app/providers.yaml` 的渠道与能力目录路径（默认 `../providers.example.yaml`，本地建议复制为 `providers.local.yaml`），`KB_EMBED_MAX_BATCH`（默认 `64`）调整知识库单批 embedding 分块上限，`CAPGATE_KAFKA_BROKERS`（默认 `kafka:9092`）、`CAPGATE_PORT` / `CAPGATE_DISTRIBUTED_PORT`（默认 `8080`）、`CAPGATE_PG_PORT`（默认 `5432`）、`CAPGATE_REDIS_PORT`（默认 `6379`）、`CAPGATE_KAFKA_PORT`（默认 `9092`，映射至 Kafka 宿主机外部监听器）、`CAPGATE_BENCHSTUB_PORT`（默认 `19090`）调整运行参数与宿主机监听端口。附加 `--profile bench` 可同步拉起本地可控压测桩 `benchstub`（`cmd/benchstub`）以在压测中剥离外网抖动。

### 本地开发

```bash
mise install
cp config.example.yaml config.yaml
cp providers.example.yaml providers.local.yaml # 可选：按需编辑后设 CAPGATE_PROVIDERS_FILE=providers.local.yaml
set -a
eval "$(sh scripts/dev-env.sh)"
export CAPGATE_KB_SERVICE_TOKEN="$KB_SERVICE_TOKEN"
set +a
export CAPGATE_DATABASE_URL='postgres://capgate:capgate@127.0.0.1:5432/capgate?sslmode=disable'
docker compose -f deploy/docker-compose.yml up -d postgres redis kafka migrate
mise exec -- go run ./cmd/worker &
mise exec -- go run ./cmd/capgate
```

`CAPGATE_LISTEN`、`CAPGATE_INSTANCE_ID`（留空时运行时自动生成唯一实例 ID 用于 `entitlement.v1` 独立消费组 `capgate-<instance_id>`）、`CAPGATE_PROVIDERS_FILE`（指定外部渠道/能力目录文件，覆盖主配置 `providers_file` 与内联目录段）、`CAPGATE_DATABASE_URL`、`CAPGATE_REDIS_URL`（以及 `CAPGATE_REDIS_*` 租约与缓存调优项）、`CAPGATE_KAFKA_BROKERS`（以及 `CAPGATE_KAFKA_*` / `CAPGATE_WORKER_*` 异步结算与 worker 调优项）、`CAPGATE_PROXY_FIRST_OUTPUT_TIMEOUT`、`CAPGATE_MCP_ON_DEMAND_THRESHOLD`、`CAPGATE_AUTH_ADMIN_TOKEN_ENV`、`CAPGATE_AUTH_DELEGATION_PRIVATE_KEY_ENV`、`CAPGATE_AUTH_DELEGATION_KEY_ID`、`CAPGATE_AUTH_DELEGATION_OLD_PUBLIC_KEYS_ENV`、`CAPGATE_KB_ADDRESS` 覆盖 YAML 对应字段，空环境变量也参与覆盖。`cmd/capgate` 启动缺少 `redis.url` 或 `kafka.brokers` 时立即 fail-fast 退出，请求清扫由 `cmd/worker` 独占运行。

`/admin/*` 使用 `auth.admin_token_env` 管理员凭证；`/v1/*`、`/mcp` 与 `/api/kb/*` 使用消费者 API Key（`Authorization: Bearer <key>`），知识库回调 `/v1/embeddings` 与 `/v1/rerank` 强制使用服务令牌与 `X-On-Behalf-Of` 单跳 EdDSA 委托令牌。`X-Client` 与 `X-Trace-Id`（缺省兼容解析 W3C `traceparent`）写入请求记录。`/healthz` 检查进程存活，`/readyz` 在两秒内检查 PostgreSQL（配置 Redis 时同步检查 Redis），`/metrics` 暴露 `capgate_*` 前缀的 Prometheus 指标。响应头 `X-Request-Id` 与请求 context、JSON 请求日志共享新生成的 ID。

在另一个终端启动本地知识库进程（导出同一组 `KB_SERVICE_TOKEN` 与 `KB_DELEGATION_PUBLIC_KEYS`，例如先 `sh scripts/dev-env.sh > deploy/.env` 再在两个终端分别 `set -a; . deploy/.env; set +a`）：

```bash
export KB_SERVICE_TOKEN='<同网关的 KB_SERVICE_TOKEN>'
export KB_DELEGATION_PUBLIC_KEYS='<同网关生成的 KB_DELEGATION_PUBLIC_KEYS>'
export KB_DATABASE_URL='postgres://capgate:capgate@127.0.0.1:5432/capgate?sslmode=disable'
export KB_STORAGE_DIR=./kbdata
export KB_GATEWAY_URL=http://127.0.0.1:8080
PYTHONPATH=kb:kb/generated mise exec -- uv run --project kb --locked python -m kb_service
```

知识库进程同时运行 gRPC 服务与两个入库 worker（默认监听 `127.0.0.1:50051`）。所有业务 RPC 在 metadata 中校验服务令牌 `authorization: Bearer <令牌>` 与网关签发的 `x-delegation` EdDSA 委托令牌，健康检查仅校验服务令牌。仅运行模型网关时，可将 `kb.address` 与 `auth.kb_service_token_env` 留空。

HTTP 单文件上传上限为 30 MiB（MCP `save_knowledge` 保持 10 MiB）。文件解析、结构分析与切块在独立子进程执行，`KB_PARSE_TIMEOUT_SECONDS`（默认 120）限定时长，Linux 上 `KB_PARSER_MEMORY_MIB`（默认 512）限定地址空间，主进程以 `KB_PARSER_OUTPUT_MIB`（默认 32）限制回传字节数；入库向量化单批分块上限由 `KB_EMBED_MAX_BATCH`（默认 64）控制。检索在召回与装载两个短事务之间经网关 `rerank-default` 重排候选，未配置、超时或出错时自动降级回 RRF 顺序并在 `search_knowledge` 的 `diagnostics.degrade_reason` 记录原因；`KB_RERANK_ENABLED`（默认 `true`）与 `KB_RERANK_MODEL`（默认 `rerank-default`）可覆盖默认行为。后台清理任务定时回收过期的软删文档、旧版本块与无引用原文件（`KB_CLEANUP_RETENTION_SECONDS` 默认 7 天，`KB_CLEANUP_INTERVAL_SECONDS` 默认 1 小时）。

`mise run proto:generate` 更新 Go 和 Python 绑定。`mise run check` 使用 Docker 跑 Go 和知识库的真实数据库集成测试，同时检查 lint、契约生成一致性与 CI 规则。

### 模型路由与回退

[渠道与能力目录示例](providers.example.yaml)（由 [运行配置示例](config.example.yaml) 引用）中的 `chat-default` 配置 Chat、Responses 两个候选，`responses-default` 使用单个 Responses 候选；调用前注入上游环境变量（如 `COMMANDCODE_API_KEY`）。`embed-default` 与 `rerank-default` 分别经非流式 `POST /v1/embeddings` 与 `POST /v1/rerank` 访问 BGE 服务（Compose 容器经 `host.docker.internal` 访问宿主机端口，宿主机直跑改为 `127.0.0.1`）。

能力候选路由支持主备顺序（`ordered`，默认）与 Nginx 平滑加权轮询（`weighted`），配合 429(`Retry-After`)/5xx 冷却降权及软前缀亲和（`auto` / `within_turn` / `session` / `off`）。代理按候选计划最多尝试三次：首个有效输出前暂存响应，连接失败、429、5xx 或提前断流触发切备；流式有效输出提交后发生断流按客户端协议发送错误帧。每个上游的 `max_concurrency` 限制在途尝试数，容量满时跳过，全部满载返回 429 `upstream_capacity`。

```bash
curl -N localhost:8080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $CAPGATE_API_KEY" \
  -d '{"model":"chat-default","messages":[{"role":"user","content":"Hello"}],"stream":true}'
```

## 包地图

| 路径 | 职责 |
| --- | --- |
| `cmd/capgate` | 配置、日志、连接池、Redis/Kafka 必填启动校验、`entitlement.v1` 广播订阅、HTTP 服务的显式组装、`-healthcheck-url` 探针子模式与停机 |
| `cmd/worker` | 启动自动建 topic，运行 Outbox Relay、分区串行批量 CTE 结算（Settler）、日汇总（Rollup）、独占带 `pg_try_advisory_lock` 的请求清扫、轻量 `/healthz`/`/readyz`/`/metrics` 监听及优雅停机 |
| `cmd/benchstub` | 仅标准库的本地可控压测桩（Chat/Responses SSE 与非流式、embedding、rerank、延迟覆盖与 `/stats` 并发统计） |
| `internal/config` | YAML、环境变量覆盖、类型解析与边界校验 |
| `internal/call` | 调用、尝试与结构化 Outcome 契约 |
| `internal/route` | 能力路由规划：有序主备 / Nginx SWRR 加权轮询、亲和回补权重与 429/5xx 冷却降权（可选 Redis fail-open 共享） |
| `internal/affinity` | 基于 `prompt_cache_key` / `trace_id` / IR 前缀指纹的软前缀缓存亲和提示（单机 LRU + 多实例 Redis fail-open） |
| `internal/protocol` | Chat、Responses、embedding、rerank 协议名与 `/v1` 共用的 JSON 错误写出 |
| `internal/protocol/ir` | 两种协议共享的请求、内容、事件、用量与按 Index 累积的 Collector |
| `internal/protocol/chat` | Chat 请求 parse/build、SSE decode/encode、流式与非流式客户端输出 |
| `internal/protocol/responses` | Responses 请求 parse/build、上游事件与整包解码、客户端输出状态机 |
| `internal/protocol/sse` | 共用 SSE 帧读取、event/data 组装、原始行扫描与单行上限 |
| `internal/protocol/chat/testdata/chat` | 五组真实请求体、SSE 录制与 Result golden；测试用进程内 HTTP 回放 |
| `internal/protocol/responses/testdata` | 五组 Responses 上游真实请求、SSE 与 Result golden |
| `internal/proxy` | `dispatch.go` 组织候选与最终交付，`buffer.go` 暂存输出直至提交，`proxy.go`、`cross.go`、`embedding.go` 与 `rerank.go` 负责共用尝试生命周期、同协议透传、IR 跨协议转换及向量/重排转发 |
| `internal/upstreamslots` | 按上游 ID 获取和释放进程内并发槽 |
| `internal/consumerslots` | 按消费者或服务槽位键限制并发（防委托嵌套死锁，支持分布式租约扩展） |
| `internal/admission` | Redis Lua 原子准入、委托两步准入、务实冷加载、租约续期与失租取消、结算脚本（`lua/*.lua`） |
| `internal/admission/redistest` | 测试启动启用 `noeviction` 策略的真实 Redis 容器 |
| `internal/metrics` | 有限基数 Prometheus 指标注册（`capgate_*`）与 `/metrics` 暴露 |
| `internal/identity` | API Key（含 L1/L2 缓存、有界负缓存、单调水位表与 `cache_set_if_fresh.lua` 防旧读回填）与内部服务身份解析、Principal 的 context 存取 |
| `internal/entitlement` | 多租户套餐、文档授权快照、L1/L2 权益缓存（继承 L2 剩余 TTL）、`entitlement.v1` 独立消费组订阅与 `advance_watermark.lua` 单调水位推进、委托实时复核 |
| `internal/delegation` | 单跳 EdDSA 委托令牌签发、验签、密钥轮换与三态 ACL 构造 |
| `internal/pricing` | 微单位费率快照与计费计算 |
| `internal/wallet` | 消费者钱包余额、幂等充值、同事务扣费与账实不变量校验 |
| `internal/outbox` | 生产端事件校验、事务 Outbox 写入、`usage.v1`（含 `usage`/`release` 类型）与 `entitlement.v1` 事件契约、幂等 Kafka producer 与 `FOR UPDATE SKIP LOCKED` Relay |
| `internal/outbox/kafkatest` | 测试启动单节点 KRaft Kafka 容器与 topic 初始化助手 |
| `internal/settle` | 按分区串行批量 CTE 钱包结算、零费用/释放意图幂等 `settle.lua` 清理、格式毒丸结构化日志+计数跳过（`missing_wallet` 与瞬态错保留前缀原位重试）与连续前缀提交 |
| `internal/rollup` | 独立消费组去重（`capgate.processed_events`）累加 `capgate.usage_daily`（跳过纯释放事件）与管理查询 |
| `internal/kafkaconsumer` | 分区串行消费循环与连续完成前缀 offset 提交 |
| `internal/settlement` | 网关与 worker 共享的唯一异步 Outbox 结算装配与清扫后 Redis 提示钩子 |
| `internal/requestid` | 请求 ID 的 context 存取 |
| `internal/admin` | 请求列表与含子请求详情、能力只读、日汇总、单快照只读 SQL 核账（`GET /admin/reconcile`）、多租户管理（含事务性 `entitlement.v1` 出站、幂等充值）与按项目隔离的 `GET /admin/traces/{trace_id}` 联合聚合 JSON 接口 |
| `internal/ledger` | 请求与尝试持久化、两段态与终态乐观锁、事务内结算钩子与带 `pg_try_advisory_lock` 的过期清扫 |
| `internal/mcproxy` | 无状态远程 Streamable HTTP MCP 代理：凭证与 `X-Trace-Id` 隔离、跨源重定向阻断、有状态对端与响应超限拦截、全分页目录缓存与局部降级、单次不重放工具调用与会话重建 |
| `internal/observe` | 请求结束后的旁路观测写入（`capgate.request_observations`，覆盖 `llm_turn`/`kb_search`/`kb_tool`/`mcp_tool`）、流式 `kb://` 引用提取与按 `trace_id` 的 `/v1 × /mcp` 联合聚合 |
| `internal/pg` | 单个 GORM 连接池、只读快照事务与 `pg_try_advisory_lock` 封装 |
| `internal/pg/pgtest` | 测试启动真实 PostgreSQL 并执行迁移 |
| `internal/server` | Gin 路由与认证/委托中间件、`/v1`、`/mcp` 与 `/api/kb` 文档管理入口、Trace 解析、请求日志与健康检查 |
| `internal/tools/kb` | 知识库 gRPC 连接、内部服务令牌、委托 metadata 透传、调用时限与上传分片 |
| `proto/knowledge/v1` | 网关与知识库的 gRPC 契约 |
| `internal/gen/knowledge/v1` | 生成的 Go Protobuf 类型和 gRPC 客户端绑定 |
| `kb/kb_service` | Python gRPC 服务、EdDSA 验签与显式 ACL（`auth.py`）、异步解析切块与 embedding、混合检索与三段重排、版本发布和延后清理 |
| `kb/generated/knowledge/v1` | 生成的 Python Protobuf 类型和 gRPC 服务绑定 |
| `kb/migrations` | 知识库 schema、扩展与检索索引 |
| `migrations` | 网关纯 SQL 迁移与基础数据 |
| `deploy` | 网关、Worker、知识库、迁移与压测桩镜像、统一基础 Compose 与双实例分布式覆盖编排及 Nginx 配置 |
| `scripts` | CI 范围、迁移只追加、汇总判定、本地密钥生成与行为测试 |

## 知识库与远程 MCP 接入

Agent 连接 `http://127.0.0.1:8080/mcp`，使用无状态 Streamable HTTP，并将消费者 API Key 放入 `CAPGATE_MCP_TOKEN` 环境变量。知识库工具及其返回字段见 [工具契约](docs/DESIGN.md#64-工具设计-v10任务查询与结构化诊断-v13)；无状态远程 MCP 上游聚合、按需懒加载（`mcp.on_demand_threshold`、`X-MCP-Exposure: deferred|full`、`find_tools` / `call_tool`）与按次计费见 [MCP 聚合设计](docs/DESIGN.md#62-mcp-v10按套餐过滤-v11诊断与任务查询-v13远程聚合与按需懒加载-v14)。

**pi 1.5.2**：

```bash
export PI_CODING_AGENT_DIR="$(mktemp -d)"
pi mcp add capgate --url http://127.0.0.1:8080/mcp \
  --bearer-token-env-var CAPGATE_MCP_TOKEN --exposure direct
pi mcp list
```

**Codex CLI 0.171.0**（在 Codex 配置目录创建 `capgate-kb.config.toml`）：

```toml
[mcp_servers.capgate]
url = "http://127.0.0.1:8080/mcp"
bearer_token_env_var = "CAPGATE_MCP_TOKEN"
```

让 Agent 调用 `list_knowledge` 浏览根目录；调用 `save_knowledge` 后可用 `get_job_status` 查询入库任务；调用记录与 Trace 聚合可通过 `/admin/requests` 与 `/admin/traces/{trace_id}` 查询。

## Codex 接入

Codex CLI 用 `codex --profile capgate` 加载 profile（将消费者 API Key 注入 `CAPGATE_API_KEY`）：

```toml
model = "chat-default"
model_provider = "capgate"
web_search = "disabled"
model_reasoning_effort = "low"

[model_providers.capgate]
name = "CapGate"
base_url = "http://127.0.0.1:8080/v1"
wire_api = "responses"
env_key = "CAPGATE_API_KEY"
http_headers = { "X-Client" = "codex@mac" }

[features]
apps = false
multi_agent = false
goals = false

[agents]
enabled = false
```

`POST /v1/responses` 共享 `/v1` 身份校验，支持流式与非流式；调用 Chat 上游时经 IR 转换，调用 Responses 上游时校验后透传并强制 `store:false`。支持范围和字段取舍见 [协议映射](docs/DESIGN.md#42-两种协议的映射要点)。
