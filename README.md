# CapGate

CapGate 是一个用 Go 编写的多租户分布式 AI 能力网关（配合 Python 私有知识库检索服务）。设计原则是将 **Agent 循环留在客户端**，而把循环要调用的、带成本与权限边界的能力统一收敛在网关后端：

- **双协议模型路由与跨协议转换**：提供 `/v1/chat/completions` 与 `/v1/responses` 双入口，支持同协议透传与基于统一 IR 的跨协议转换；`/v1/embeddings` 与 `/v1/rerank` 接入向量与重排模型。路由支持主备顺序（`ordered`）与平滑加权轮询（`weighted`，Nginx SWRR）、429/5xx 冷却降权、软前缀缓存亲和（`auto` / `within_turn` / `session` / `off`）及首段有效输出提交前自动切备（提交后断流严禁切备拼流）。
- **分布式准入与零差额异步结算**：Redis Lua 原子准入（消费者/上游并发租约、TPM 限流、余额预留）与长流续租；PostgreSQL 乐观锁状态机 + 事务性 Outbox + Kafka (`usage.v1`) 分区串行批量 CTE 结算（Settler）与日汇总（Rollup），配合只读单快照核账接口 `GET /admin/reconcile` 保障账实一致。
- **多租户隔离、即时撤权与单跳委托**：API Key 鉴权与套餐能力过滤，采用两级权益水位缓存（L1 LRU + L2 Redis + Kafka `entitlement.v1` 独立消费组、KIP-345 静态成员与 15m Lookback 启动追赶）；网关与知识库服务之间通过单跳 EdDSA（Ed25519）委托令牌、独立服务并发槽（防嵌套死锁）和全 RPC 显式文档 ACL 实现零存在性泄漏隔离。
- **私有知识库（KB）与无状态远程 MCP 聚合**：`/mcp` 以无状态 Streamable HTTP 统一暴露渐进式知识库工具（`list_knowledge` / `search_knowledge` / `grep_knowledge` / `read_document` / `save_knowledge` / `get_job_status`）与远程 MCP 上游工具，支持按需懒加载折叠（`find_tools` / `call_tool`）与按次微单位计费；`/api/kb/*` 支持 Markdown、纯文本、HTML 及带文字层 PDF（单文件上限 30 MiB）子进程隔离解析，内置 ParadeDB BM25 + pgvector HNSW + 双路共识平滑 RRF + 标题感知 Rerank + 标题边界段落装载。
- **端到端可观测性**：统一贯通 `X-Request-Id` 与 `X-Trace-Id`（兼容 W3C `traceparent`），通过 `GET /admin/traces/{trace_id}` 聚合 `/v1 × /mcp` 调用链与 `kb://` 引用观测，提供 `/healthz`、`/readyz` 与 Prometheus `/metrics`。

---

## 系统架构

```text
客户端（Agent Harness / CLI / 管理脚本）
   │ /v1  /mcp  /api/kb  /admin                     ┌──▶ OpenAI 兼容模型供应商（Chat / Responses）
   ▼                                                │
┌────────────┐   ┌────────────┐                     ├──▶ 向量 / 重排服务（/v1/embeddings, /v1/rerank）
│ capgate-a  │   │ capgate-b  │ ────────────────────┼──▶ 无状态远程 MCP 上游（Streamable HTTP）
└─────┬──────┘   └─────┬──────┘                     └──▶ kb 服务（Python, gRPC）── /v1 委托回调 ──▶ capgate
      │                │
      ├──── Redis ─────┤   并发租约、TPM、余额预留、两级权益水位缓存、冷却与软亲和
      │                │
      └── PostgreSQL ──┘   requests、attempts、request_observations、plans/keys/grants、
              │            wallets、wallet_entries、outbox、usage_daily、kb schema（ParadeDB + pgvector）
              ▼  Outbox Relay
            Kafka  ── usage.v1 ──────▶ Settler（分区串行批量 CTE 结算）、Rollup（日汇总）
                   ── entitlement.v1 ▶ 每个 capgate 实例（独立消费组，推进版本水位）
```

核心进程分工：

| 组件 | 入口 | 职责 |
| --- | --- | --- |
| 网关实例 | `cmd/capgate` | 对外提供 `/v1`、`/mcp`、`/api/kb`、`/admin`；强制校验 Redis / Kafka 配置；订阅 `entitlement.v1` 推进 L1 水位 |
| 异步 Worker | `cmd/worker` | 启动自动建 topic，运行 Outbox Relay、Settler、Rollup 与带 `pg_try_advisory_lock` 的过期请求清扫 |
| 知识库服务 | `kb/kb_service` | Python gRPC 服务 + 异步入库 Worker；校验服务令牌与 EdDSA 委托令牌；子进程隔离解析与混合检索重排 |
| 本地压测桩 | `cmd/benchstub` | 仅标准库的可控 SSE / Embedding / Rerank 桩服务，用于在压测中剥离外网抖动 |

---

## 实测与量化评测

以下数据均在隔离 Docker Compose 栈上经独立审计核验，均标明测试条件与适用边界：

### 1. 分布式准入、账务不变量与双活撤权

| 评测项 | 测试条件与范围 | 实测结果 |
| --- | --- | --- |
| **固定并发吞吐** | 双活 `capgate-a/b` + Nginx + PG 17 + Redis 7.4 + Kafka 3.9.1 + 本地 `benchstub`（~200ms 模拟流） | `200c` 同协议 Chat→Chat：`580.16 RPS`（`0%` 错误，First-SSE p99 `281.20 ms`）；跨协议 Responses→Chat IR：`506.21 RPS`（`0%` 错误） |
| **阶梯闭环压测** | 隔离双活栈 `50 → 200 → 500 → 200c` 四档完成（每档 25s） | 累计 `80,334` 笔 HTTP 200；`200c` `851.44 RPS`（TTFT p99 `90.79 ms`）；`500c` `1,307.36 RPS`（TTFT p99 `321.06 ms`，观测到 PG 连接池排队与单盘 WAL sync 瓶颈，不宣称 500c 稳态无瓶颈） |
| **账务容灾核账（`SIGKILL`）** | `200c × 5,000` 付费请求运行中 `SIGKILL capgate-a`；另测 8 类单窗口故障（提交前切备、提交后断流禁切备、取消、`admitting`/`running` 强杀） | 入网关 `4,947` 笔（`4,846 ok + 101 abandoned`，故障转移瞬间 Nginx 返 `53` 笔 `504`），`0` 重复 POST；`SUM(requests.cost) == SUM(wallet_entries)` **零差额**，Redis 租约与 `pending` 归零，`/admin/reconcile` `clean=true`；8/8 故障窗口通过 |
| **官方真线缆状态机探针** | 4 笔真实上游 API 调用（流式正常、同前缀缓存命中 `1,152/1,363`、首帧取消 `client_canceled`、真实 `HTTP 400`） | 探针前后 `/admin/reconcile` 均 `clean=true`，取消与 400 样本均 `0` 扣费（仅验证网关内账与协议状态机，不含供应商外部月结对账） |
| **双活撤权与宕机重启追赶** | Kafka `entitlement.v1` + KIP-345 静态成员 + 15m Lookback + 3s 有界就绪等待 | 重启后 5 轮 L1 预热双活撤权：`capgate-a/b` p50 **`103.77 / 103.83 ms`**（max `110.66 ms`），`0` 复活；`SIGKILL` 宕机期吊销 Key，存活节点 `377.67 ms` 拒流，故障节点重启至 `/readyz` 就绪（`105.59 ms`）后首请求即 **`3.86 ms`** 返 `401`（随后 5s 20 次探测 `0` 复活；计时自 `/readyz` 就绪后起算） |
| **远程 MCP 折叠与多租户隔离** | 25 工具远程 MCP 聚合（`on_demand_threshold=10`）；租户 B 仅授权 3/25 工具 | 按需折叠 `result.tools` 体积 **`16,939 B → 1,631 B`（`-90.37%`）**；租户 B 直调与 `call_tool` 未授权探测 `0` 越权、`0` 穿透上游 |

### 2. 私有知识库（KB RAG v2）质量消融与检索延迟

- **质量消融条件**：28 份中英多格式技术文档（`7,960` chunks）、250 题冻结盲测集（220 正例 + 30 负例；Holdout 200 题 = **176 正例** + 24 负例；`173/176` 为指定来源找证据工况，全程未向系统传入 gold path 过滤）。使用官方开源权重 `BAAI/bge-m3` 与 `Qwen/Qwen3-Reranker-0.6B` 经真实网关 `/v1/embeddings` 与 `/v1/rerank` 执行。
  - **Holdout 176 正例 `LP8`（Top-8 装载后全证据交付率）**：Baseline（`6k` 预算）→ Final（`C1..C5`，`12k` 预算）由 **`67.61%` 提升至 `77.84%`（`+10.23 pp`）**，Rerank `MRR@10 = 0.9263`、`nDCG@10 = 0.8705`。
  - **关键分项归因**：
    - PDF 窄 NFKC（C1）+ Rerank 注入有效文档标题（C2）+ `load_passages` 标题边界断段（C3）：220 正例**跨标题串段由 `89 → 0`**（C2→C3 `87 → 0`，Holdout `72 → 0`）。
    - 双路共识平滑 RRF（C4）+ 默认装载预算 `6k → 12k`（C5）：Holdout `LP8` 联合增益 **`+8.52 pp`**（`69.32% → 77.84%`，`+15/-0`，双侧精确 McNemar `p=6.10e-5`）；固定 C4 仅调 C5 预算贡献 **`+7.95 pp`**（`69.89% → 77.84%`，`p=0.00012`）；预算截断失败组由 **`35 → 8`**（All 220 正例，Holdout `33 → 8`）。*（注：C5 预算翻倍同步增加上下文输入，非同成本收益。）*
- **KB gRPC 检索延迟拆因（7,960 块）**：
  - **测试条件**：查询向量已预热、关闭精排（`KB_RERANK_ENABLED=false`）、丢弃前 5 题实测 245 题稳态 **KB gRPC 层耗时**（`pool` 组同时启用 `psycopg-pool` 连接池与共享 `httpx.AsyncClient`）。
  - **结果**：连接池化 + `KB_BM25_MAX_PARALLEL_WORKERS=0`（避免小表拉起 PG `Gather Merge` 5 workers）将 KB gRPC 检索 **p50 从 `372.55 ms` 降至 `86.80 ms`（`4.29×` / `-76.7%`）**，**p99 从 `449.79 ms` 降至 `112.57 ms`（`-75.0%`）**；BM25 DB p50 从 **`229.39 ms` 降至 `72.12 ms`**（真表 `EXPLAIN ANALYZE` `225.59 ms → 71.63 ms`）。
  - **边界声明**：同连接方式内切换并行度（`pool` 内）Top-50 哈希一致率为 `249/250`，跨 `direct` 与 `pool` 比较一致率为 `183/250`（哈希不区分并列顺序或成员差异）。本项仅报告 KB gRPC 层延迟降幅，**不主张跨配置无损/100% 召回等价**。

### 3. Agentic RAG 联调评测（配合 Dura 4 个只读 KB MCP 工具）

- **测试条件**：50 题 Holdout 子集（42 道可答题 + 8 道负例：3 ACL 拒访、2 歧义、3 不可答；42 可答题包含多跳/跨文档、精确事实与单跳改写），同模型通道下对比单轮强基线（`C1..C5 + 12k` 预算）与多轮工具取证（Dura 挂载 `list` / `search` / `grep` / `read` 4 只读 KB MCP 工具）。
- **结果**：
  - **42 可答集**：Answer Pass 由 **`52.4% (22/42)` 提升至 `81.0% (34/42)`（`+28.6 pp`，双侧精确 McNemar `p=0.0018`）**；Grounded Pass 观察增益为 `52.4% → 69.0%`（`+16.7 pp`，`p=0.0923`，在 `α=0.05` 下未达统计显著，仅作观察值报告）。
  - **完整 50 题全集（含 8 负例）**：Answer Pass `48.0% → 70.0% (35/50)`，Grounded Pass `48.0% → 60.0% (30/50)`。
  - **缓存与零存在性泄漏 ACL**：累计 193 轮调用实测前缀缓存命中率 **`98.85%`**（未缓存输入 Token 较纯本地 `bash` 方案降低 ~46%）；独立 8/8 ACL 回归验证公开 Key 在 `search` / `grep` / `read` 上零受限文档存在性泄漏，3 题 `full_key` 正控正常可读。*（注：纯本地 `bash` 方案在 42 可答集同样可作答，Answer Pass 为 `78.6%`，但未缓存输入消耗高 `1.85×` 且缺乏集中式文档 ACL 隔离与单点计费核账。）*

---

## 快速开始

### 1. Docker Compose（单实例）

需要 Docker Compose `v2.24.0+`。先生成本地多租户密钥与 Ed25519 委托密钥对写入 `deploy/.env`，并补充上游模型密钥 `OPENAI_API_KEY`（示例目录 [providers.example.yaml](providers.example.yaml) 默认配置通用 `openai-chat` / `openai-responses` 上游，并附带 DeepSeek / OpenRouter / Gemini 模板；使用示例 `embed-default` / `rerank-default` 入库时需在宿主机 `18080` 提供 OpenAI 兼容的 `BAAI/bge-m3` 与 `BAAI/bge-reranker-v2-m3` 服务，或将目录指向云端/可达地址）：

```bash
sh scripts/dev-env.sh > deploy/.env
echo 'OPENAI_API_KEY=sk-your-key' >> deploy/.env

docker compose -f deploy/docker-compose.yml up --build -d

# 将 deploy/.env 导出到当前 Shell，避免后续管理接口调用返回 401
set -a && source deploy/.env && set +a

curl -i http://127.0.0.1:8080/healthz
curl -i http://127.0.0.1:8080/readyz
curl -i -H "Authorization: Bearer $CAPGATE_ADMIN_TOKEN" http://127.0.0.1:8080/admin/reconcile
docker compose -f deploy/docker-compose.yml exec kb python -m kb_service.healthcheck
```

Compose 会依次拉起 ParadeDB（PG 17）、Redis（`--maxmemory-policy noeviction`）、单节点 KRaft Kafka（`apache/kafka:3.9.1`，默认 3 分区），执行 `capgate` 与 `kb` 数据库迁移，随后启动 `kb`、`worker` 与 `capgate`。就绪后可使用 `$CAPGATE_ADMIN_TOKEN` 调用 `/admin/*` 创建项目、套餐、消费者并签发消费者 `CAPGATE_API_KEY` 与文档授权。

### 2. 双实例分布式运行（`capgate-a` + `capgate-b` + Nginx）

叠加 [deploy/docker-compose.distributed.yml](deploy/docker-compose.distributed.yml) 验证多实例共享准入、水位广播与排空切换（前提同上已生成 `deploy/.env`）：

```bash
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.distributed.yml up --build -d

set -a && source deploy/.env && set +a

curl -i http://127.0.0.1:8080/nginx-health
curl -i http://127.0.0.1:8080/readyz
curl -i -H "Authorization: Bearer $CAPGATE_ADMIN_TOKEN" http://127.0.0.1:8080/admin/reconcile
```

附加 `--profile bench` 可同步拉起本地可控压测桩 `benchstub`（默认端口 `19090`）。

### 3. 调用验证（`/v1` 与 `/mcp`）

签发消费者 API Key 并设置 `CAPGATE_API_KEY` 后即可经 `/v1/chat/completions` 或 `/v1/responses` 调用能力：

```bash
curl -N http://127.0.0.1:8080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $CAPGATE_API_KEY" \
  -d '{"model":"chat-default","messages":[{"role":"user","content":"Hello"}],"stream":true}'
```

Agent 客户端连接 `http://127.0.0.1:8080/mcp`（无状态 Streamable HTTP，Bearer Token 注入 `CAPGATE_MCP_TOKEN`）即可使用知识库与聚合远程 MCP 工具。例如在 Codex CLI 中配置：

```toml
# 模型网关（Responses 协议，经 IR 转换或透传）
[model_providers.capgate]
name = "CapGate"
base_url = "http://127.0.0.1:8080/v1"
wire_api = "responses"
env_key = "CAPGATE_API_KEY"

# 知识库与远程 MCP 聚合入口
[mcp_servers.capgate]
url = "http://127.0.0.1:8080/mcp"
bearer_token_env_var = "CAPGATE_MCP_TOKEN"
```

### 4. 本地开发

```bash
mise install
cp config.example.yaml config.yaml
cp providers.example.yaml providers.local.yaml # 按需修改上游与能力映射

sh scripts/dev-env.sh > deploy/.env
echo 'OPENAI_API_KEY=sk-your-key' >> deploy/.env
set -a && source deploy/.env && set +a
export CAPGATE_KB_SERVICE_TOKEN="$KB_SERVICE_TOKEN"
export CAPGATE_PROVIDERS_FILE=providers.local.yaml
export CAPGATE_DATABASE_URL='postgres://capgate:capgate@127.0.0.1:5432/capgate?sslmode=disable'

docker compose -f deploy/docker-compose.yml up -d postgres redis kafka migrate
mise exec -- go run ./cmd/worker &
mise exec -- go run ./cmd/capgate
```

在另一个终端加载同一份 `deploy/.env` 启动本地知识库服务（默认监听 `127.0.0.1:50051`；仅运行模型网关时可将 `kb.address` 与 `auth.kb_service_token_env` 留空）：

```bash
set -a && source deploy/.env && set +a
export KB_DATABASE_URL='postgres://capgate:capgate@127.0.0.1:5432/capgate?sslmode=disable'
export KB_STORAGE_DIR=./kbdata
export KB_GATEWAY_URL=http://127.0.0.1:8080
PYTHONPATH=kb:kb/generated mise exec -- uv run --project kb --locked python -m kb_service
```

常用开发校验命令：`mise run proto:generate` 更新 Go / Python Protobuf 绑定，`mise run check` 运行 Go + Python 集成测试、lint 与契约检查。

---

## 配置说明

运行配置拆分为主配置 [config.example.yaml](config.example.yaml)（端口、PG/Redis/Kafka、生命周期、鉴权与 MCP 折叠阈值）和渠道能力目录 [providers.example.yaml](providers.example.yaml)（上游供应商、能力候选路由/亲和/冷却/微单位定价、远程 MCP 上游）。环境变量优先级高于 YAML（空值亦覆盖）：

| 类别 | 常用环境变量 | 说明 |
| --- | --- | --- |
| **挂载与目录** | `CAPGATE_CONFIG_PATH`、`CAPGATE_PROVIDERS_PATH`、`CAPGATE_PROVIDERS_FILE` | Compose 挂载路径或本地外部能力目录路径（建议本地复制为 `providers.local.yaml`） |
| **上游模型密钥** | `OPENAI_API_KEY`（及自定义模板如 `DEEPSEEK_API_KEY`、`OPENROUTER_API_KEY`、`GEMINI_API_KEY`） | 对应 `providers.yaml` 中 `upstreams[].api_key_env` |
| **鉴权与委托** | `CAPGATE_ADMIN_TOKEN`、`CAPGATE_KB_SERVICE_TOKEN`、`KB_SERVICE_TOKEN`、`CAPGATE_DELEGATION_PRIVATE_KEY`、`KB_DELEGATION_PUBLIC_KEYS` | 管理面凭证、内部服务令牌与 Ed25519 单跳委托密钥对（可由 [scripts/dev-env.sh](scripts/dev-env.sh) 生成） |
| **依赖与拓扑** | `CAPGATE_LISTEN`、`CAPGATE_INSTANCE_ID`、`CAPGATE_DATABASE_URL`、`CAPGATE_REDIS_URL`、`CAPGATE_KAFKA_BROKERS` | `cmd/capgate` 启动缺少 `redis.url` 或 `kafka.brokers` 时立即 fail-fast 退出；`CAPGATE_INSTANCE_ID` 留空时自动生成唯一实例 ID |
| **代理与 MCP** | `CAPGATE_PROXY_FIRST_OUTPUT_TIMEOUT`、`CAPGATE_MCP_ON_DEMAND_THRESHOLD` | 首字超时（默认 `45s`）；远程 MCP 自动懒加载阈值（默认 `10`，设 `0` 关闭，支持请求头 `X-MCP-Exposure: deferred\|full` 覆盖） |
| **知识库服务** | `KB_EMBED_MAX_BATCH`、`KB_RERANK_ENABLED`、`KB_RERANK_MODEL`、`KB_BM25_MAX_PARALLEL_WORKERS`、`KB_PARSE_TIMEOUT_SECONDS`、`KB_PARSER_MEMORY_MIB` | 默认嵌入批大小 `64`、启用 `rerank-default`（失败自动降级回 RRF）、解析子进程超时 `120s` / Linux 内存上限 `512 MiB`；小表检索可设 `KB_BM25_MAX_PARALLEL_WORKERS=0` 关闭事务级 BM25 并行 |

---

## 文档与仓库索引

- **设计文档**：
  - [目标设计（docs/DESIGN.md）](docs/DESIGN.md)：核心抽象、协议 IR 映射（[§4.2](docs/DESIGN.md#42-两种协议的映射要点)）、权益水位与委托、MCP 聚合与懒加载（[§6.2](docs/DESIGN.md#62-mcp-v10按套餐过滤-v11诊断与任务查询-v13远程聚合与按需懒加载-v14)）、KB 工具契约（[§6.4](docs/DESIGN.md#64-工具设计-v10任务查询与结构化诊断-v13)）与 Redis / Outbox / Kafka 结算架构。
  - [演进路线（docs/MVP.md）](docs/MVP.md)：版本边界与里程碑演进记录。
  - [协作约定（AGENTS.md）](AGENTS.md)：仓库规范与提交约定。
- **核心包结构**：

| 路径 | 职责 |
| --- | --- |
| `cmd/capgate` / `cmd/worker` / `cmd/benchstub` | 网关主进程、Outbox/结算/清扫 Worker 与本地可控压测桩 |
| `internal/protocol/{ir,chat,responses,sse}` | Chat / Responses 解析编码、统一 IR 跨协议转换与真实录制 golden 测试 |
| `internal/proxy` / `internal/route` / `internal/affinity` | 尝试调度、提交前缓冲切备、`ordered`/`weighted` 路由、冷却降权与软前缀亲和 |
| `internal/admission` / `internal/identity` / `internal/entitlement` / `internal/delegation` | Redis Lua 原子准入与续租、两级权益水位缓存、`entitlement.v1` 订阅与 EdDSA 单跳委托 |
| `internal/ledger` / `internal/wallet` / `internal/outbox` / `internal/settle` / `internal/rollup` | 乐观锁账本、事务 Outbox、Kafka Relay、分区串行批量 CTE 结算与日汇总 |
| `internal/mcproxy` / `internal/tools/kb` / `internal/observe` / `internal/admin` | 无状态远程 MCP 代理、KB gRPC 客户端、旁路引用观测、Trace 聚合与只读核账 `/admin/reconcile` |
| `kb/kb_service` / `proto/knowledge/v1` / `migrations` / `kb/migrations` | Python 知识库 gRPC 服务、子进程隔离解析切块、混合检索重排、Protobuf 契约与 SQL 迁移 |
| `deploy` / `scripts` | 多阶段 Docker 镜像、基础与双实例 Compose 编排、Nginx 配置、CI 脚本与密钥生成助手 |

---

## License

本项目采用 **GNU Affero General Public License v3.0（AGPL-3.0）** 开源，详见 [LICENSE](LICENSE)。

> **许可证说明**：Python 知识库服务（`kb/`）中的 PDF 解析与 Markdown 结构抽取依赖了采用 AGPL-3.0 协议的 [PyMuPDF / PyMuPDF4LLM](https://github.com/pymupdf/PyMuPDF)，因此仓库整体以 AGPL-3.0 发布。
