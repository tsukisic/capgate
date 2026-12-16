# AI 能力网关目标设计

本文是全部版本完成后的目标设计。MVP 的范围、里程碑、预留的接缝和版本顺序见 [MVP.md](MVP.md)。标题后的 `[v1.x]` 表示该部分在哪个版本落地。

## 1. 定位

### 1.1 它做什么

一个用 Go 写的能力网关。Agent 循环、状态机与沙箱留在客户端或外部 Agent Harness 里，循环要调用的、有成本的能力挂在网关后面：

- **模型**：OpenAI Chat Completions 和 Responses 两种协议入口，流式按 token 计量；默认连接同一第三方平台 Command Code 的 Chat 与 Responses 两个上游条目，同时通过 `/v1/embeddings` 与 `/v1/rerank` 接入向量与重排模型，其他供应商通过配置加入。
- **工具**：经 MCP 暴露知识库检索、精确匹配、分块读取、目录浏览、笔记入库、任务查询，以及聚合的无状态远程 Streamable HTTP MCP 上游工具（支持按需懒加载与按次计费）。

每次调用走同一条管线：

```text
认身份 → 查权益 → 准入（并发租约 + TPM + 余额预留）→ 调用能力 → 结束记账 → 异步结算 / 旁路观测
```

新增一种模型能力只需在配置里声明它的协议、候选和价格，再写进某个套餐，管线保持不变。这是检验抽象的标准。

### 1.2 部署与身份形态

网关统一运行在多租户（`api_key`）架构下：项目内的消费者各自持有 API Key（第二阶段可扩展 JWT），管理员经独立 `admin_token_env` 通过 `/admin` JSON API 配置项目、套餐、消费者、钱包充值与文档授权；内部知识库回调使用服务凭据配合网关签发的单跳 EdDSA 委托令牌。全部认证实现统一走 `IdentityResolver` 接口并输出 `Principal`，下游管线只认 `Principal`。本地开发可通过 [scripts/dev-env.sh](../scripts/dev-env.sh) 生成管理员令牌、内部服务令牌与 Ed25519 委托密钥对。

### 1.3 关键技术点

| 技术 | 落在哪里 | 解决的问题 |
| --- | --- | --- |
| Redis + Lua | 准入：并发租约、TPM、余额预留、两级水位缓存 [v1.2] | 多实例共享并发与额度上限；失租主动取消本地调用、崩溃占用超时回收；版本水位挡住旧读回填 |
| PostgreSQL 事务 | 请求终态乐观锁与 outbox 同事务；结算批次内流水去重与按钱包合并扣款同事务 [v1.2] | 记账与发事件原子提交；防止清扫与正常结束双算；重复投递只扣一次 |
| Outbox + Kafka | `usage.v1` 用量事件、`entitlement.v1` 权益变更广播 [v1.2] | 热路径无跨请求钱包行锁竞争；按消费者分区串行批量更新热点钱包；下游独立扩展与重放 |
| 协议 IR | Chat Completions ↔ IR ↔ Responses [v1.0] | 两种协议互转，首个有效内容判断、回退、计量与错误帧只针对 IR 写一次 |
| 单跳委托令牌 | 网关 → 知识库 → 网关（EdDSA）[v1.1] | 知识库代用户调用 embedding 和 rerank，费用记到 `sub` 名下、并发走服务槽防嵌套死锁，知识库无法冒用他人身份 |
| Agentic RAG × 联合观测 | 知识库三段式重排管线 + MCP 工具 + 旁路观测表 [v1.0 / v1.3] | 修复 BM25 召回并经短事务安全接入 `/v1/rerank`；打通 `/v1 × /mcp` 调用树、检索漏斗、缓存命中与引用可追溯闭环 |
| 无状态远程 MCP 聚合 | `internal/mcproxy` + 按需懒加载 + `per_call` 计费 [v1.4] | 统一多租户精确权限、按次预留结算、凭证/重定向/体积防护与 `find_tools`/`call_tool` 上下文折叠 |

准入与结算在传统预扣异步落库模式上推进三步：消息通过 Transactional Outbox 与账本同事务落盘（含零费用终态与准入中断的 `release` 释放意图）再由 relay 投递 Kafka；预留按估算冻结、结束后按单向状态机补差并由 settler 经 `settle.lua` 原子核销；并发槽按带 TTL 的租约管理并由存活方校验未过期后续期，失租即取消本地上游调用。

### 1.4 不做

Agent 循环编排与容器沙箱、Graph RAG、自动参数搜索（RSI）、项目之上的组织层级与细粒度 RBAC、真实支付（充值由带幂等键的管理接口完成）、Web 控制面板与后台管理前端、把 YAML 能力配置迁入 PostgreSQL、非 MCP 通用第三方 HTTP 工具与有状态/stdio/OAuth MCP 代理、多跳递归委托、JWT 撤销黑名单、一次性 `jti`、全 Redis 在线 `epoch` 关闸无损重建、Anthropic Messages 与 Gemini 协议、Responses 服务端会话状态。知识库是独立的 Python 服务，实现完整的 RAG 链路（第 6.3–6.6 节），以 MCP 工具与 `/api/kb/*` 文档管理接口的形式挂在网关后面。

## 2. 核心抽象

### 2.1 对象

- **Project**：租户。一家公司或一个应用对应一个项目；项目里有用户、文档和授权。
- **Principal**：一次请求的调用方，字段 `project_id`、`consumer_id`、`caller_id`、`kind`（`end_user | service`）、`plan_id`。
- **Consumer**：项目里的用户，是账本、钱包、配额和文档权限的归属单位。
- **Plan**：一组允许调用的能力及消费者整体并发上限、TPM 与是否强制余额（`enforce_balance`）。文档权限按消费者单独授权（`kb_grants`），不放在套餐里。
- **Capability**：YAML 配置里声明的一种逻辑可调用能力契约，带 `kind`（`chat | embedding | rerank | tool`）、可选 SLA `metadata`（`display_name`、`context_window`、`max_output_tokens`、`reasoning_levels`，透出至 `GET /v1/models` 与 `GET /admin/capabilities`）、有序候选与可选微单位价格。能力与渠道按三层心智模型解耦：
  1. **Upstream（物理渠道）**：绑定 `base_url`、`protocol`、`api_key_env` 与 `max_concurrency`（或远程 MCP 上游 `mcp_upstreams`）。
  2. **内联 `(upstream, model)` 目标**：候选条目将逻辑能力映射到具体物理渠道与上游模型名（及可选权重）。
  3. **Capability（逻辑契约）**：对外暴露给客户端与套餐的稳定能力名，可按需构成 **1:1 直通**（单候选模型）、**1:N 路由池**（多候选主备或加权容灾）或 **1:1 工具**（内置 KB 工具 / 命名空间化远程 MCP 工具）。

### 2.2 不变量

1. 发现和执行查同一份权益：`/v1/models` 与 MCP `tools/list` 列出的能力集合，与所有 `/v1` 模型执行入口和 `tools/call` 的放行判定使用同一份 `Plan + kb_grants`。
2. 每个进入账本的请求在 PG 里有且只有一行 `requests`，通过条件终态更新保证至多一个赢家写入 `attempts` 与扣费事件；每个实际计费的请求最终至多产生一条扣费流水（`wallet_entries.request_id` 唯一）。
3. 健康稳态下，一个消费者在途请求数不超过套餐并发上限（v1.1 进程内按槽位键执行，委托回调走 `svc:kb` 服务槽；v1.2 起由 Redis 共享租约覆盖全部网关实例），一个上游账户的在途尝试数不超过其 `max_concurrency`（0.3.0 进程内按上游 ID 执行；v1.2 起由 Redis 共享租约覆盖全部网关实例）。租约失效时网关主动取消本地上游调用；极端进程暂停或网络分区下的上游实际停止窗口超出网关控制，另行测量。
4. 钱包余额 = 充值合计 − 扣费合计，可以随时用一条 SQL 校验。
5. 正常稳态下透支有上界：仅在实际用量超过预留量时发生，单次超出量受 `max_tokens` 约束。零费用终态与准入中断均同事务落盘可重试释放意图由 settler 收敛 Redis 挂起项；PG 账实不变量通过只读 `GET /admin/reconcile` 随时核验。
6. 知识库的所有读写与任务查询 RPC 均按显式可见文档谓词执行项目与权限隔离；知识库代用户发起的子调用只能使用委托令牌与当前套餐交集内的能力，费用记到令牌的 `sub` 名下；系统承诺文档发布幂等与网关请求级扣费幂等。

### 2.3 一次请求的生命周期

下图是 v1.2 之后的完整账务形态（v1.0 只有默认身份与直接写入 `running`/终态，v1.1 加入多租户、微单位计费与单跳委托，v1.2 引入 Redis 与 Kafka，v1.3 追加请求结束后的旁路观测摘要）。

0.3.0 在路由成功后插入一行 `running` 请求。候选循环在进程内获取并释放上游槽，保留按顺序发起的尝试及最终结果。MCP 的 `tools/call` 在参数校验和转发前写入 `kind=tool`、`protocol_in=mcp` 的父请求，能力名取该工具名，单次 POST 批处理时每个调用生成独立请求 ID。

```text
gw 实例                                 Redis                    PostgreSQL               Kafka / worker
───────                                 ─────                    ──────────               ──────────────
1 解析身份、读权益（L1 LRU → L2 Redis → PG）
2 INSERT requests(admitting, reserve) ──────────────────────────▶
3 准入 Lua（admit.lua）────────────────▶ 消费者租约 + TPM + p:rid(reserved)
  拒绝 → 即时抢 admitting 终态(收 0)
4 UPDATE requests admitting→running ────────────────────────────▶ 仅赢家允许发上游
5 每次尝试：上游租约 Lua ──────────────▶ 上游租约（长流与慢非流式均续租，失租 cancel）
  调上游、转发流
6 结束事务（首句抢 running 终态）───────────────────────────────▶ UPDATE requests 终态 RETURNING
                                                                  仅赢家 INSERT attempts + outbox(usage.v1)
7 结束 Lua（仅改仍为 reserved 的 p:rid）▶ p:rid → finalized + TPM 补差 + 释放租约
  旁路观测（v1.3，最佳努力）────────────────────────────────────▶ INSERT request_observations
                                                                  relay 取 outbox ──────▶ usage.v1
                                                                                          settler 消费
                                                                  CTE 去重流水 + 按钱包汇总 ◀┘
8 结算 Lua（settle.lua）◀─────────────────────────────────────── 原子删 p:rid + 单调 version 刷余额
                                                                                          按分区连续前缀提交 offset
```

## 3. 架构

```text
客户端（Codex / pi / Agent Harness / 管理脚本）
   │ /v1  /mcp  /api/kb  /admin                       ┌──▶ 模型供应商（Chat / Responses 协议）
   ▼                                                  │
┌────────────┐   ┌────────────┐                       ├──▶ 自建 BGE 服务（embedding / rerank）
│ capgate-a  │   │ capgate-b  │ ──────────────────────┼──▶ 远程无状态 MCP 上游（Streamable HTTP）[v1.4]
└─────┬──────┘   └─────┬──────┘                       └──▶ kb 服务（Python，gRPC）── /v1 回调 ──▶ capgate
      │                │
      ├──── Redis ─────┤   租约、TPM、余额预留、两级权益水位缓存、冷却与软亲和 [v1.2]
      │                │
      └── PostgreSQL ──┘   requests、attempts、request_observations、plans/keys/grants、
              │            wallets、wallet_entries、outbox、usage_daily、processed_events
              ▼  outbox relay [v1.2]
            Kafka  ── usage.v1 ──────▶ settler（分区批量扣余额）、rollup（日汇总）
                   ── entitlement.v1 ▶ 每个 capgate 实例（独立 group，推高版本水位）
```

进程：

- `cmd/capgate`：纯后端对外入口，生产启动强校验 Redis 与 Kafka 配置，可单实例或双实例（`capgate-a`/`capgate-b`）运行。
- `cmd/worker`（v1.2）：outbox relay、settler、rollup 与独占请求清扫，支持多实例（清扫由 `pg_try_advisory_lock` 防重扫）。
- [`cmd/benchstub`](../cmd/benchstub/main.go)（v1.2）：仅标准库的本地可控 SSE 压测桩，支持 Chat/Responses、embedding、rerank、延迟覆盖与 `/stats` 峰值并发计数，用于压测中剥离外网抖动与上游限流，测量网关附加延迟与异步结算吞吐；日常功能验收与 Agentic RAG 评测使用真实上游。
- `kb/`（Python）：知识库服务，包含 gRPC 服务端和入库 worker，经网关 `/v1` 调用 embedding 与 rerank。

两个网关实例是 Redis 租约存在的理由：滚动升级时旧实例还在跑长时间的流式请求，新实例已经开始接新请求，两边必须看到同一个消费者与上游账户的在途占用。单实例时进程内信号量就够用。

### 3.1 健康检查与优雅停机 [v1.0；配合负载均衡排空 v1.2]

- `/healthz`：进程存活即返回 200，供容器重启策略使用。
- `/readyz`：检查 PG 与 Redis，探测超时为 2s，任一不可达或处于排空期返回 503（实现见 [基础设施路由](../internal/server/server.go) 与 [网关入口](../cmd/capgate/main.go)）。
- `/metrics`：暴露有限基数 `capgate_*` Prometheus 指标（请求计数/耗时、准入结果、权益与 API Key 缓存、租约续期与失租、钱包冷加载、上游尝试与冷却计数、首包耗时、知识库重排降级计数、授权远程 MCP 工具调用计数与耗时 `capgate_mcp_tool_calls_total{upstream,status}` / `capgate_mcp_tool_duration_seconds{upstream}` 及 `capgate_settle_poison_messages_total{reason}`，见 [指标包](../internal/metrics/metrics.go)），同时注册标准 Go 运行时（`go_*`）、进程（`process_*`）与数据库连接池（`go_sql_*`）采集器。`cmd/capgate` 另支持按需启用的环境变量 `CAPGATE_PPROF_LISTEN`（默认空完全禁用；非空时开启 mutex 采样并在独立 `http.Server` 仅挂载 `net/http/pprof`，不进入主 Gin 路由，随进程优雅退出）。
- 连接池与上游 keepalive：PG（`database.max_open_conns: 10`、`database.max_idle_conns: 5`、`database.conn_max_lifetime: 0`）、Redis（`redis.pool_size: 0` 沿用 go-redis 默认）、Proxy（`proxy.max_idle_conns_per_host: 128`，且 `MaxIdleConns >= max(512, max_idle_conns_per_host*4)`）均支持 YAML 与 `CAPGATE_*` 环境变量覆盖，Nginx 上游连接池默认 `keepalive 256`（见 [配置示例](../config.example.yaml) 与 [Nginx 配置](../deploy/nginx.conf)）。注意知识库服务 [documents.py:124](../kb/kb_service/documents.py#L124) 当前无连接池（按请求直连 `psycopg.AsyncConnection.connect`），规划 PG `max_connections` 预算时须将并发 KB 请求连接数纳入考量。

HTTP 生命周期由 [server.Lifecycle](../internal/server/lifecycle.go) 持有排空状态、请求时限、根 context 和在途 handler 计数；[shutdown](../cmd/capgate/main.go) 按以下顺序协调停机。关闭连接后继续等待 handler 的独立限时记账完成，随后关闭连接池。

网关收到 SIGTERM 后按顺序执行：

1. 标记为排空中，`/readyz` 改为返回 503，等待负载均衡摘除（默认 5s）。
2. 调用 `http.Server.Shutdown`：停止接受新连接，等待在途请求结束。流式请求的 handler 返回前连接都算活跃，所以 Shutdown 会等它们输出完。
3. 超过排空上限（默认 120s）后取消剩余请求的 `context`，已输出的请求按断流记为 `broken_after_output`，尚未输出的记为 `upstream_failed`。
4. 网关等待 handler 完成独立限时记账后关闭 PG、Redis 与权益订阅。请求清扫由 [cmd/worker](../cmd/worker/main.go) 独占运行；worker 暴露轻量健康与指标监听（`worker.health_listen`，默认 `:8081`，提供 `/healthz`、检查 PG/Redis 的 `/readyz` 与 `/metrics`）供 `-healthcheck-url` 探针检查，停机时停止拉取、完成当前 `Relay`/`Settler`/`Rollup`/`Sweep` 批次并按分区连续完成前缀提交 offset 后退出。

[配置示例](../config.example.yaml) 维护生命周期默认值，[配置校验](../internal/config/) 维护允许范围。清扫年龄须留出 `max_request_duration + 落账宽限`，避免与正常结束的写库窗口冲突。Compose 的停机宽限覆盖就绪等待和排空时限；自定义这两个时限时同步调整 [基础 Compose](../deploy/docker-compose.yml) 与 [双实例分布式覆盖](../deploy/docker-compose.distributed.yml) 的宽限。distroless 网关与 worker 容器分别通过 [网关入口](../cmd/capgate/main.go) 与 [Worker 入口](../cmd/worker/main.go) 的 `-healthcheck-url` 探针子模式探测 `/readyz`（[基础 Compose](../deploy/docker-compose.yml) 将 `worker` 容器内的 `CAPGATE_WORKER_HEALTH_LISTEN` 固定为 `":8081"` 以与探针保持对齐；非 Compose 运行形态仍支持通过配置或环境变量自定义或置空关闭 `worker.health_listen`），配合 [Nginx 配置](../deploy/nginx.conf)（关闭流式缓冲、仅在连接失败时切换实例）完成双实例负载均衡与排空。

## 4. 协议层 [v1.0]

### 4.0 同协议透传 [Chat 0.1.0，Responses 0.2.0]

[Chat](../internal/server/chat.go) 与 [Responses](../internal/server/responses.go) 分别提供解析、错误码与调度请求。两者共用 [入口流程](../internal/server/v1.go)，依次限长读取、解析校验、查找候选、开始记账、调度、写入终态并记录 `call` 日志。解析错误的 message 保留字段位置。入口协议、原始字节、IR 与 custom 表组成请求值。[候选调度](../internal/proxy/dispatch.go) 按候选独立构造上游正文，请求值在候选之间保持不变。SSE 按行读取、空行结束一帧并 Flush，Chat 以 `[DONE]` 标记正常结束，Responses 以 response.completed 或 response.incomplete 标记正常结束；EOF 提前出现记为 broken_stream。选定的同协议响应保留上游状态与正文；流式有效内容边界和失败交付见 §4.3。

HTTP Client 整体超时为零；克隆自 `http.DefaultTransport` 的 `*http.Transport` 显式配置连接池参数（`MaxIdleConns=512`、`MaxIdleConnsPerHost=128`、`IdleConnTimeout=90s`）与响应头上限 60 秒；流读取有独立的 120 秒空闲计时器，收到一行后重置，超时取消上游 context。所有读 SSE 的模型尝试（含跨协议下游非流式）额外受 `proxy.first_output_timeout`（默认 45s，范围 `1s..10m`）约束：仅在首个有效 IR/SSE 输出事件（`Event.StartsOutput()`）到达时停表，SSE 注释行（如 `: keep-alive`）或空心跳/纯角色帧不会停表；取消归因严格分层——父 context 专责客户端取消、停机、失租与总截止 `MaxRequestDuration`，子 attempt context 专责 `FirstOutputTimeout`，并与首个有效输出到达加锁同步消除竞态。SSE 单行上限 8 MiB，超过上限（含 scanner 缓冲超限）记为 `sse_line_too_large`；一帧内各 data 行累计上限 8 MiB，上游一直不发空行分隔时内存有界，超过记为 `sse_frame_too_large`；首字超时记为 `upstream_first_output_timeout`，流空闲到期记为 `upstream_idle_timeout`，其余读错误或缺少协议终止帧的 EOF 记为 `broken_stream`。流在读错误或 EOF 处留下的未以换行结束的尾部按 SSE 规则丢弃，不转发给客户端。入口请求体上限 32 MiB，超过上限返回 413，其他正文读取失败返回 400。两种读取失败都在 JSON 错误体的 message 中保留读取原因。客户端 context 取消会关闭上游请求，最终状态为 `client_canceled`；代理返回前关闭响应体并停止计时器。

[call 契约](../internal/call/call.go) 定义 Call、Attempt、Outcome 与内部传输原因 Status，持久化终态由 Attempt.Terminal 统一映射。Outcome 返回终态、可选 usage、可选首包观察时间、结束时间、attempts 与 `Rerouted`（仅当成功或已提交交付的候选节点偏离本请求实际候选计划首位 `candidates[0]` 时为真，覆盖槽满跳过与提交前切备；SWRR 正常选中非首位配置节点、亲和正常命中或冷却规划时降位均属计划首位，不计改道，且与亲和 `StoodIn` 解耦）；每次 attempt 包含上游、模型、协议、起止时间、HTTP 状态和用量。Attempt.FirstByteAt 由代理首次读到上游响应正文字节时设置，写入 attempts.first_byte_ms。Attempt.FirstOutputAt 与 Outcome.FirstOutputAt 在流式交付首个有效内容，或含有效内容的非流式整包就绪时设置，写入 requests.first_output_ms。角色帧、空内容与纯 usage 帧到达时，首字节可已有值，首个有效内容时间保持为空。跨协议非流式请求通过 IR 收集上游流，整包就绪前断流按输出前失败处理。Attempt.Terminal 使用 FirstOutputAt 判定部分输出失败。usage 缺失保持 nil，流式使用上游提供的 usage 帧；网关对 Chat 上游的 stream:true 设置 stream_options.include_usage:true，保留其他 stream_options 字段，因为兼容上游依赖此选项才在流末报告 usage；usage 帧原样透传。报告用量时 usage_status=reported，否则 unknown。handler 在 DispatchCandidates 前创建请求记录，返回后用独立于客户端取消的 context 持久化 Outcome，代理层保持与账本解耦。身份与记账由入口组装。

### 4.1 IR [0.2.0]

客户端协议和上游协议各写一对编解码器，两两之间不直接转换：

```text
客户端请求 ──parse──▶ ir.Request ──build──▶ 上游请求
上游响应流 ──decode─▶ ir.Event 流 ──encode──▶ 客户端响应流
                        └──collect──▶ ir.Result（非流式客户端）
```

类型、字段与类型化状态以 [IR 契约](../internal/protocol/ir/ir.go) 为维护位置；Chat 的请求映射见 [请求编解码](../internal/protocol/chat/request.go)，响应映射见 [响应编解码](../internal/protocol/chat/response.go)。

`Request` 携带两种协议都能表达、且会改变模型行为的字段：消息、工具、工具选择、最大输出 token、temperature、top_p、parallel_tool_calls 、reasoning effort 和 stream。工具选择区分未设置、auto、none、required 与指定函数；指定函数带名称。可选采样值和并行开关用指针保留“未设置”，工具 Strict 同样保留未设置与 false 的区别。Tool 保存名称、描述、JSON 参数 schema 与 Strict。

Chat 的 `max_tokens` 与 `max_completion_tokens` 都映射到 MaxTokens，同时给出时后者优先；build 统一输出真实上游接受的 `max_tokens`。stream 为 true 时 build 请求上游报告 usage。文本与图片 URL、工具调用及工具结果映射到 Message 的 Part；工具参数保留 JSON，推理文本映射到 reasoning Part。Chat 的 `reasoning_effort` 与 Responses 的 `reasoning.effort` 映射到类型化的 ReasoningEffort；Command Code Chat 接口接受该字段。

只有一种协议拥有的字段（如 Chat 的 stop、seed、response_format、frequency_penalty、n）留在原始请求：同协议路径透传这些字段，跨协议路径经 IR 构建时丢弃。Chat 解码与转换读取第一个 choice；同协议透传保留上游返回的全部 choice。

角色、内容、事件、结束原因与用量字段由 [IR 契约](../internal/protocol/ir/ir.go) 维护；[Collector](../internal/protocol/ir/ir.go) 按工具调用 Index 独立累积参数，文本和推理的连续增量归并到对应 Part，usage 缺失保持 nil。响应 ID、模型名与创建时间由调用者提供。流式与整包解码分别供流式转发和非流式收集使用；客户端编码器在尾部 usage 到齐后输出协议终止标记。

[SSE 帧读取器](../internal/protocol/sse/sse.go) 统一维护行长度上限、原始行扫描与 event/data 分帧，两个协议解码器共用。同协议代理逐行转发原始字节，同时观察完整帧与协议终止状态。

管线里所有和协议无关的规则都写在 IR 上：

- **首个有效内容**：第一个 `EventTextDelta`、`EventReasoningDelta` 或 `EventToolCallStart` 事件。两条路径共用字节暂存：跨协议事件直接交给客户端编码器，编码后的响应头与字节保留在网关；确认首个有效内容后先提交暂存，再实时输出。首个有效内容之前失败可换候选。同协议路径暂存响应头和原始行，非流式路径读取完整正文后再提交。
- **计量**：只读 `EventUsage` 事件。
- **断流**：首个有效内容提交后，缺少协议终止帧的 EOF、空闲超时、行或帧超限、上游错误事件、整体 deadline 与停机取消，统一由候选交付收口调用客户端协议的错误帧写出接口，随后 Flush 并关闭。Chat 写 `data: {"error":{"message":...,"type":"gateway_error","code":...}}`，省略 `[DONE]`；Responses 写 `response.failed`，response 的 status 为 failed 并携带 error，沿用编码器的 sequence_number，已打开的 output item 保持当前状态。同协议在原始字节之后追加错误帧，并跟踪上游 Responses 的 response ID 与序号；跨协议沿用当前客户端编码器。客户端断开时停止写出。
- **语义总线横切能力**：`ir.Request` 提供协议无关的前缀指纹（`AffinityFingerprint`，基于系统提示、工具定义与首条用户消息）、工具循环状态识别（`InToolLoop`）及图文分离的输入 token 预估（`EstimateInputTokensWithRaw`，图片固定视觉预算避免 base64 膨胀误杀准入，同时以剔除图片 URL 字节后的原始正文下界兜底同协议透传字段）；`ir.Event` 同时驱动流式 `kb://` 引用提取（`observe.CitationExtractor`）。

客户端协议和上游协议相同时，原始字节直接转发，解码器旁路运行，只用来判断首个有效内容、读取 usage、识别正常结束与上游错误；旁路解码不了的帧照常转发，观察只跳过这一帧。

### 4.2 两种协议的映射要点

| 概念 | Chat Completions | Responses |
| --- | --- | --- |
| 系统提示 | `messages[role=system]` | `instructions`，或 `input[role=developer/system]` |
| 对话历史 | `messages[]` | `input[]`：message、`function_call`、`function_call_output` 三类 item |
| 工具调用 | assistant 消息的 `tool_calls[]` | 独立的 `function_call` item，带 `call_id` |
| 工具结果 | `role=tool` 消息，带 `tool_call_id` | `function_call_output` item，带 `call_id` |
| 流式文本 | `choices[0].delta.content` | `response.output_text.delta` |
| 流式工具参数 | `delta.tool_calls[i].function.arguments`，按 `index` 拼接 | `response.function_call_arguments.delta`，按 `output_index` 归位 |
| 结束原因 | `finish_reason` | `response.completed` / `response.incomplete` 的 `incomplete_details.reason` |
| usage | `prompt_tokens` / `completion_tokens`，需 `stream_options.include_usage` | `response.completed` 里的 `input_tokens` / `output_tokens` |

Responses 入口 [0.2.0] 的请求映射见 [请求解析器](../internal/protocol/responses/request.go)，事件状态机及整包响应见 [编码器](../internal/protocol/responses/response.go)，跨协议读取与写出见 [代理](../internal/proxy/cross.go)。请求由类型化线格式直接构造 IR；工具参数的 JSON 对象校验由 IR 维护。事件及 output item 使用具名结构，文本用 Builder 累积，流式与非流式共用结束原因映射；非流式由 Result 直接构造响应。

跨协议统一请求流式上游，由候选调度按上游协议选择请求构建方式与事件读取器，按入口协议选择输出编码器。handler 提供请求与调用信息，客户端输出对象持有 custom 工具表、流式编码器和非流式 Collector。代理在独立 consume 边界交付事件；流式逐帧 Flush，非流式汇总后输出。attempt 开始、HTTP 请求与收尾由同协议和跨协议路径共用，SSE LineReader 统一读取原始行、检查长度并触发空闲计时器重置。首字节、首个有效内容、usage、取消、行与帧上限和空闲时限沿用 §4.0 的语义。0.3.0 在客户端交付边界统一应用 [暂存与提交](../internal/proxy/buffer.go)，候选回退和输出后错误帧见 §4.3。协议名由 [Protocol](../internal/protocol/protocol.go) 的类型化常量贯穿配置、调用、attempt 与账本读写。

四种组合共用候选分派：Chat → Chat、Responses → Responses 保留原始协议字节；Chat → Responses、Responses → Chat 经 IR 转换。Responses 同协议也先执行 Parse 校验，保持两类上游一致的功能边界。其他供应商通过上游配置加入。

Responses 上游请求构建见 [Build](../internal/protocol/responses/build.go)，流式与整包解码见 [Decoder](../internal/protocol/responses/decode.go)。system 文本按消息顺序合并为 instructions；文本、图片、函数调用与函数结果按原顺序写入 input；工具结果中的文本与图片放在同一个 function_call_output 的内容数组中，纯文本结果用字符串。assistant 历史 reasoning Part 丢弃，避免发送缺少上游签发 id 或加密内容的 reasoning item。MaxTokens 写入 max_output_tokens，推理强度写入 reasoning.effort，store 固定 false。

同协议代理通过协议观察接口读取帧、正常结束状态和上游错误状态。Chat 观察者识别 [DONE]，Responses 观察者识别 completed/incomplete；复制循环统一处理接口结果。

Responses 解码器按工具出现顺序分配从零开始的工具下标，后续参数通过 output_index 找到同一工具。reasoning_summary_text 与 reasoning_text 的 delta 映射到 ReasoningDelta；其余 item/part 生命周期和 done 事件作为冗余状态忽略。completed 与 incomplete 才结束正常读取；缺少终止事件的 EOF 记为断流。终止 response 的 usage 用于计量；max_output_tokens、content_filter 分别对应 length、content_filter，正常含函数调用对应 tool_calls。failed 与 error 转为 EventError。

custom_tool_call 在流式 input.done 与整包 output 中统一转换为工具调用；input 封装为单字符串参数对象，正常结束原因对应 tool_calls。

Command Code 的 deepseek/deepseek-v4-flash 接受任意名称 custom 工具：echo（text 格式）实测返回 custom_tool_call，input 为 hello。因此 Responses 同协议保留 custom 工具原始请求；跨协议沿用 custom 与 function 的映射。

状态机先发 response.created、response.in_progress，再按首次出现顺序分配 output_index 和网关 item id。文本与 reasoning 类型切换时关闭旧 part 和 item；工具各自保持打开以接收交错参数，尾部 usage 到齐后关闭所有 item 并发 response.completed。length 与 content_filter 对应 response.incomplete。reasoning 使用 reasoning_summary_part 与 reasoning_summary_text 事件，Codex 实际显示推理摘要。sequence_number 从零递增；response id 由 request_id 派生。custom 参数完整到齐后解析 input，发 custom_tool_call_input.delta/done 与 custom_tool_call item，确保字符串转义和 Unicode 完整。

请求字段与历史规则：

- instructions 作为 system 消息；字符串 input 作为 user 消息。message 的 developer/system 归一到 system，input_text/output_text 和 input_image 映射到文本及图片 Part。
- 连续 function_call/custom_tool_call 归入同一 assistant 消息；call_id 对应 tool_call_id。custom 历史 input 封装为单字符串参数 input，工具结果转换为 tool 消息。两种协议解析工具结果时，只含图片的结果都先补一个空文本结果，调用标识由它携带（[ToolResultParts](../internal/protocol/ir/ir.go)）；构建上游请求时空文本块保留 `text` 字段。
- function 工具保留名称、描述、schema 和 strict；custom 工具转换为单 input 字符串参数的 function，原描述及 format 加入工具描述，调用编码回 custom_tool_call。参数到齐后不是完整的 `{"input": ...}` 对象（例如上游在输出上限处截断）时，该 custom_tool_call 以 incomplete 状态和空 input 输出，响应状态仍由结束原因决定。
- model、stream、max_output_tokens、temperature、top_p、parallel_tool_calls、tool_choice、reasoning.effort、prompt_cache_key 映射到 IR（跨协议时保留非空 `prompt_cache_key`，store 固定为 false，include、client_metadata 和其他未知顶层字段丢弃；同协议保留原始字段，仅替换 model 并强制 store:false）。
- previous_response_id 和内置工具（web_search、file_search 等），以及未知工具、item、content 类型返回 400 unsupported_feature。请求字段类型错误返回 400。
- reasoning input item 丢弃。Codex 回传的可读 summary 在真实多轮工具任务中丢弃后正常完成，保持无状态历史规则。

[Codex 请求录制](../testdata/responses/) 包含初始请求及两轮 function_call/function_call_output/reasoning 历史；请求文本中的本地路径和称呼已匿名化，prompt_cache_key 使用固定占位值。录制中的 function 工具映射，namespace 工具拒绝，gw profile 关闭应用、MCP、多代理和搜索后只发送本地函数工具。profile 配置见 [README](../README.md#codex-接入)。

候选耗尽或停止回退后，上游 `401`/`403` 在提交前于同协议与跨协议路径统一拦截，返回网关生成的 `502 Bad Gateway`（`code=upstream_error`），避免泄露渠道凭证错误；其余同协议非 2xx 沿用上游状态码与原始正文，其中 Chat/Responses/Embedding/Rerank 429 均透传并规范 `Retry-After`（缺失或非正/非法值默认 `1`）；跨协议非 2xx 由候选循环按客户端协议格式返回，沿用上游状态码，code 为 `upstream_error`，message 保留上游 `error.message`（429 同样输出规范 `Retry-After`）；最多读取 64 KiB 错误正文，提取 `error.message`，缺失时使用 HTTP 状态文本。提交前触发整体总截止 `MaxRequestDuration` 或最终候选 `FirstOutputTimeout` 统一返回 `504 Gateway Timeout`（`upstream_timeout`）；提交前检测到 HTTP 200 SSE 流内 `rate_limit_error` 耗尽所有候选时返回网关 `429 Too Many Requests`（`rate_limit_error`）与 `Retry-After`。上游 2xx 后读取失败（断流、空闲超时、行或帧超限）且客户端尚未收到任何字节时，返回 502 `upstream_error`，message 为失败原因；流式输出已开始时客户端保留已收到的部分，若原上游错误 SSE 帧已交付给客户端则不再追加第二个终止错误帧，否则补写 §4.1 定义的错误帧。解析错误通过 ErrUnsupportedFeature 分类，400 message 保留字段位置。网关保存请求与尝试元数据，响应内容由客户端携带历史。

对照：higress `plugins/wasm-go/extensions/ai-proxy/provider/claude_to_openai.go` 为每对协议写一个直接转换器，N 种协议需要 N² 个；IR 方案需要 2N 个编解码器。

### 4.3 回退规则 [0.3.0；分布式租约 v1.2]

- 能力声明候选列表与可选路由策略（[路由包](../internal/route/route.go)与[冷却跟踪](../internal/route/cooldown.go)）：支持 `ordered`（默认有序主备）与 `weighted`（Nginx 平滑加权轮询 SWRR，亲和命中时回补权重防流量倾斜）。冷却分级处理：HTTP `429` 与 HTTP 200 SSE 流内 `rate_limit_error` 按 `reason="rate_limit"` 立即冷却（解析 `Retry-After` 并夹紧到 `[base_duration, max_duration]`）；HTTP `401`/`403` 按 `reason="auth_error"` 立即冷却 `max_duration`；HTTP `408` 与空闲超时走 `reason="timeout"` 常规退避，连续 5xx 走 `reason="server_error"` 指数退避；`FirstOutputTimeout` 维护独立于 5xx/transport/timeout 的连续失败计数（单次仅切备不冷却，连续达到 `failure_threshold` 触发 `reason="first_output_timeout"` 冷却，任一成功重置全部连续计数）。配置 Redis 时通过 `cool:{upstream}` 跨实例共享，独立 500ms 短超时、strict fail-open。[候选调度](../internal/proxy/dispatch.go)按规划顺序最多发起三次尝试，共用请求的整体时限。
- **缓存价值感知软亲和（Soft Prompt-Cache Affinity）**：多候选 Chat/Responses 能力在调度前由 [亲和存储](../internal/affinity/affinity.go) 惰性按 `prompt_cache_key > trace_id > ir.Request.AffinityFingerprint()` 解析亲和键（仅在显式键均为空时计算前缀指纹；单机使用有界内存 LRU，配置 Redis 时以共享 `{global}` hash tag 的 `aff:{global}:lru` + `aff:{global}:val` 经 Lua 脚本执行全局硬容量 4096 条 LRU 淘汰与 5 分钟 TTL，值采用结构化 JSON 存储 `Target{Upstream, Model, CrossTurnEligible, StoodIn}` 及写版本并向后兼容旧版 NUL 分隔 `upstream\0model` 条目——滚动升级窗口内新实例可读旧条目，旧实例读到新 JSON 时按软 miss 回退并可能以旧格式覆写，全量升级后自动收敛且绝不污染模型名；独立 500ms 短 socket 超时且严格 fail-open，杜绝在 `noeviction` 下耗尽准入 Redis 内存）。支持 `auto`（默认缓存价值感知亲和）、`within_turn`（仅在 Agent 工具回环 `IR.InToolLoop()` 内锁上游，新用户轮次按策略重新分流）、`session`（跨轮无条件粘滞）与 `off` 模式。在 `auto` 模式下：上一响应发出 `EventToolCallStart`（含已交付工具调用但流中断的部分响应，仅记本轮绑定）或本次处于 `IR.InToolLoop()` 时始终写入/维持交付节点且工具回环必锁（不受 token 阈值与 `StoodIn` 影响）；普通非工具回环轮次仅在 `PromptTokens >= 1024 || CachedTokens >= 1024` 时标记 `CrossTurnEligible=true`，短普通问答结束后仅按启动时观测版本条件清理旧绑定（防止误删并发写入的新工具绑定），读路径在普通轮次忽略 `CrossTurnEligible==false`；`ordered` 策略下非主节点交付标记 `StoodIn=true`，普通轮次命中 `StoodIn==true` 且主节点已过冷却可再试时放弃替补亲和回切主节点（`weighted` 每请求仅推进一次 SWRR，不触发 `StoodIn` 回切）。旁路 `TurnPayload` 记录 `affinity_hit` 与 `in_tool_loop`。
- [暂存与提交](../internal/proxy/buffer.go) 在候选之间隔离响应头和正文。流式在首个有效内容处提交；非流式（含跨协议非流式收集上游 SSE，在首个有效 IR 事件停 `FirstOutputTimeout` 表但保持提交前可切备）在整包就绪后交付。同协议的角色帧、空内容和纯 usage 帧可在首个有效内容前暂存；成功结束时，即使只有元数据也交付响应。
- [尝试分类](../internal/call/call.go) 统一驱动回退和记账。首个有效内容前的连接失败、响应头超时、`401`/`403`/`408`/`429`、5xx、HTTP 200 SSE 流内 `rate_limit_error`、提前 EOF、`FirstOutputTimeout`、空闲超时、行或帧超限、缺失上游密钥记为 `retryable_error`，候选循环继续。`400`/`404` 等不可重试的上游 HTTP 错误记为 `fatal_error`，直接交付该错误。整体 deadline（`StatusRequestTimeout`）、客户端取消和停机不可重试并结束候选遍历。
- 流式有效内容已提交或非流式整包已就绪后停止回退。中断记为 `broken_after_output`；若为同协议流内上游错误帧（含 `rate_limit_error`）且已向客户端交付则不追加第二个终止错误帧（流内 `rate_limit_error` 照常触发立即 `rate_limit` 冷却），其余已提交中断按 §4.1 补写客户端协议的错误帧。已报告的 usage 保留，缺失时记 `unknown`。客户端断开会取消上游请求，账本记录 `client_canceled` 与 `canceled`。
- [进程内槽](../internal/upstreamslots/slots.go) 在每次尝试前按上游 ID 非阻塞获取，尝试结束时释放。容量满时跳过该候选，跳过项无 attempt，也不计入三次上限。全部候选跳过时返回 429 `upstream_capacity` 并附带 `Retry-After`（默认 `1`；若全部候选均处于冷却中则取最小剩余冷却秒数且不少于 `1`），请求记 `rejected`，attempts 为空。有实际尝试时，候选耗尽后交付最后一次尝试的结果。v1.2 以 Redis 共享租约接替进程内槽。
- 请求的首个有效内容耗时以请求开始为基准，取最终尝试的观察时间。

## 5. 身份与权益 [默认身份 v1.0，多租户与委托 v1.1，水位缓存与广播 v1.2]

### 5.1 IdentityResolver

[身份解析器](../internal/identity/identity.go)将通过认证的 Principal 写入请求上下文。Principal 记录项目、计费消费者、调用方、身份类型、套餐 ID、消费者权限版本和套餐版本。健康检查与 `/metrics` 公开，`/admin/*` 使用独立管理员凭证，其余业务入口统一校验消费者 API Key 或双凭据委托。

| 实现 | 读取 | 找不到或失效时 |
| --- | --- | --- |
| `api_key` | `Authorization: Bearer <key>`，sha256 后查 `capgate.api_keys` | 401；已撤销的 Key 或被禁用的消费者同样拒绝 |
| `jwt`（第二阶段） | 校验产品方 JWKS，`sub` 映射 consumer，套餐取 claim | 401 |

关键约束：
- `/admin/*` 使用独立的 `admin_token_env` 管理员凭证，与消费者身份分离；
- 发现与执行统一鉴权：`GET /v1/models`、所有 `/v1` 模型执行入口（chat、responses、embeddings、rerank）共用套餐能力判定，MCP `tools/list` / `tools/call` 进一步要求匹配的授权模式，禁止绕过模型列表按已知模型名直接调用；
- [权益加载](../internal/entitlement/entitlement.go)按身份中的项目、消费者与两个版本，从 PostgreSQL 同一次读取取得套餐和文档授权。认证到权益加载之间若发生权限变更，本次请求返回 401，客户端可重试。
- `svc:kb` 凭证仅在 `/v1` 识别为服务身份，且强制校验 `Authorization` 服务凭据与 `X-On-Behalf-Of` 单跳委托令牌，验签或父账本校验失败返回 401 `invalid_delegation`（第 5.3 节）。

### 5.2 权益缓存与版本水位 [v1.2]

权益 = 套餐能力与配额 + consumer 状态（是否禁用）+ Key 状态 + 文档授权。配置 `redis.url` 时启用两级缓存（未配置时直查 PG）：读取顺序为进程内 L1 LRU（继承 L2 剩余 TTL，上限 30s ±10%）→ L2 Redis `ent:{consumer_id}`（TTL 10min ±10%）→ PG（设明确查询超时 `redis.pg_fallback_timeout` 以确保水位保留期覆盖在途回填），每实例每键经 `singleflight` 合并回源。实现见 [两级权益缓存](../internal/entitlement/cache.go)、[API Key 缓存与有界负缓存](../internal/identity/cache.go)、[负缓存淘汰脚本](../internal/identity/lua/neg_key_set.lua)（通过 `key:neg:lru` 在 `noeviction` 下维持严格容量上限）、[本地水位与回写守卫](../internal/identity/watermark.go)及 [L2 守卫脚本](../internal/identity/lua/cache_set_if_fresh.lua)。

管理员在 [管理写入接口](../internal/admin/access.go) 修改套餐、禁用消费者、撤销 Key 或变更 `kb_grants` 时，在同一 PG 事务里从独立序列 `capgate.entitlement_epoch_seq` 递增单调 `entitlement_epoch`（与钱包 `capgate.wallets.version` 严格分离）并写入 `entitlement.v1` outbox 事件。每个持有 L1 缓存的网关实例由 [cmd/capgate](../cmd/capgate/main.go) 启动 [权益广播订阅器](../internal/entitlement/subscriber.go)，以独立 consumer group（`capgate-<instance_id>`，可通过 `instance_id` / `CAPGATE_INSTANCE_ID` 指定或自动生成唯一标识）消费该 topic，并启用 Kafka KIP-345 静态成员资格（`InstanceID` 同 `capgate-<instance_id>`）与 15 分钟回看偏移量（`ConsumeStartOffset` / `ConsumeResetOffset` 均使用 `LookbackOffset(15m)`）：前者避免实例 `SIGKILL` 重启撞上默认 45s `session.timeout.ms` 再均衡窗口，后者依托水位推进的严格单调幂等语义封死无历史提交偏移分区与闪断重连期间的撤权盲区。**硬约束：禁止双活或多实例共享同一 `CAPGATE_INSTANCE_ID`**，否则静态成员同 ID 互踢会导致分区震荡与撤权漏消费。收到事件后，**不裸 `DEL` 删空缓存，而是经 [水位推进脚本](../internal/entitlement/lua/advance_watermark.lua) 原子推高保留期 `≥ L2 TTL`（且覆盖 `+10%` 抖动与在途 PG 回源超时）的 `ent:wm:{scope}` 水位、淘汰低于水位的 L2/L1 旧缓存并推进进程内本地水位**；L1 与 L2 的回写逻辑（`cache_set_if_fresh.lua` + 锁内本地水位校验）仅在全部关联水位 `<= incoming_epoch` 时才允许写入，防止“删缓存后在途旧读携带旧版本回填复活已撤销 Key”。

- 正常撤权生效延迟 = outbox relay 延迟 + Kafka 消费延迟，跨双实例均在 1 秒内生效。
- 启动 HTTP 监听前对 `Subscriber.Ready()` 做有界等待（默认 3s）：`Ready()` 仅表示订阅器已完成初始分区分配，不等价于全分区积压追平；超时或上下文取消时输出含 `entitlement_degraded=true` 的告警日志后照常启动 HTTP 服务。
- Kafka 不可用时，撤权上界按从禁用提交起算的 L1/L2 真实剩余 TTL 如实界定（L1 继承 L2 剩余 TTL，不额外延长有效期），不阻断网关存活；强安全边界的委托回调（[LoadDelegated](../internal/entitlement/entitlement.go)）直查 PG 权威状态，不依赖异步广播。

缓存保护边界如下：

| 问题 | 在网关里的样子 | 做法与诚实边界 |
| --- | --- | --- |
| 重复无效 Key 探测 | 同一无效或已撤销 API Key 反复刷接口 | 短 TTL（60s）+ 容量上限的负缓存 `key:{sha256}=none`，衡量重复无效 Key 命中率；对每次更换随机 Key 的洪泛不依赖负缓存承载，由入口限流与格式预检处理 |
| 击穿 | 热点套餐或消费者缓存失效时大量并发同时回源 | 进程内 `singleflight` 按键合并并发回源（承诺范围为每实例、每键） |
| 雪崩 | 同一批缓存同时到期 | TTL 加 ±10% 随机抖动 |

### 5.3 代理调用与单跳委托令牌

系统不提供无委托令牌的服务回调回退，强制实行**单跳委托（仅 `CapGate → kb_service → CapGate` 一跳，不支持多跳递归）**：网关在每次向知识库发起 RPC（含 `/mcp` 与 `/api/kb/*` 的 unary 调用和流式上传）时，签发 EdDSA JWT 委托令牌放入 gRPC metadata `x-delegation`：

| claim | 含义 |
| --- | --- |
| `iss` | `capgate` |
| `aud` | `svc:kb`，仅该服务身份可使用 |
| `sub` | 承担费用的 `consumer_id` |
| `pid` | 归属的 `project_id` |
| `rid` | 父请求 ID，子调用记为它的子请求 |
| `tid` | `trace_id`，串联跨服务因果链 |
| `acl` | 该消费者的显式文档读写授权列表（保留 `(prefix, tags)` 配对及无限制/显式集/拒绝三态） |
| `caps` | 签发允许代调的能力上限（检索：`embed-default`、`rerank-default`；入库：`embed-default`；不回调模型的纯读/管理 RPC：`[]`） |
| `perm_ver` | 签发时的权限版本（同时记录 `consumer` 与 `plan` 两个版本） |
| `exp` | 检索与普通 KB RPC 为有效 gRPC deadline + 5s（无 deadline 时默认 `kb.DefaultTimeout + 5s`）；入库任务为 24h（持久化在 `kb.ingest_jobs.delegation`） |

网关持有私钥、知识库只持有公钥（网关配置形状见 [配置示例](../config.example.yaml) 的 `auth.delegation`，知识库通过 `KB_DELEGATION_PUBLIC_KEYS` 环境变量注入 `kid -> PKIX PEM/base64` 公钥映射，轮换期间保留旧公钥至已发令牌自然到期）；知识库能验签但无法伪造令牌。签发与网关侧验签见 [委托令牌](../internal/delegation/token.go)，知识库侧验签与三态 ACL 见 [知识库认证](../kb/kb_service/auth.py)，gRPC metadata `x-delegation` 注入见 [gRPC 客户端](../internal/tools/kb/client.go)。Python gRPC 健康检查沿用服务凭据。

知识库回调网关 `/v1/embeddings` 或 `/v1/rerank` 时携带双凭据：`Authorization: Bearer <svc:kb 凭证>` 与 `X-On-Behalf-Of: <委托令牌>`。回调校验见 [委托鉴权中间件](../internal/server/auth.go)，按以下顺序处理：

1. 验证服务凭据，且服务身份必须等于令牌 `aud`；非服务身份传入 `X-On-Behalf-Of` 直接返回 401 `invalid_delegation`。
2. 固定校验 `alg=EdDSA`、`typ=JWT`、`kid`、`iss`、单目标 `aud`、`exp`，核对 `rid/pid/sub` 与父账本一致；校验失败返回 401。
3. 实时复查 `sub` 状态（`disabled_at IS NULL`）、`perm_ver`（`consumer` 与 `plan` 双版本）与当前套餐，能力取 `token.caps ∩ sub 当前套餐`，越权返回 403 `forbidden`（不被 `svc:kb` 套餐能力列表拦截合法的 `rerank-default` 回调）。
4. 计费归属取 `sub`，`parent_request_id` 取 `rid`，`caller_id` 记为 `svc:kb`；回调未自带 trace 头时回退使用令牌 `tid`。
5. 并发与配额隔离：余额预留和 TPM 记在 `sub` 名下；并发槽由 [消费者并发槽](../internal/consumerslots/slots.go) 管理，普通请求占 `consumer_id` 槽（上限取消费者当前套餐 `max_concurrency`），委托回调占用 **`svc:kb` 服务槽**（上限取 `svc:kb` 套餐 `max_concurrency`），不占 `sub` 槽，根治用户 `max_concurrency=1` 时工具父请求等待子回调的嵌套死锁。

明确设计边界：
- **不做 JWT 黑名单**：回调准入实时复查 `sub` 状态与权限版本，禁用消费者或权限变更后立即阻断所有后续收费回调（未完成入库任务随之终止并记录可重提错误）；
- **不做一次性 `jti`**：大文件入库需分批复用同一 24h 令牌，由 `sub` 的 TPM/余额与 `svc:kb` 并发槽兜底；
- **入库撤权与重嵌边界**：尊重 `kb` 与 `capgate` schema 隔离，撤权即时阻断所有后续网关收费回调；已通过最后一次 embedding 或 `skip_duplicate` 快路径进入发布收尾的文档不跨 schema 直查 `capgate.*`，界定为已放行收尾。worker 失去租约重试可能重嵌已完成批次，系统精确承诺**文档发布幂等与网关请求级扣费幂等**。令牌不写入日志。

## 6. 能力层

### 6.1 模型 [v1.0；rerank 与微单位计费 v1.1]

上游、候选顺序和并发配置以 [渠道与能力目录示例](../providers.example.yaml)（由 [运行配置示例](../config.example.yaml) 经 `providers_file` 引入）为准。配置保留在 YAML 中不迁入 PG，并支持运行配置（`config.yaml`）与渠道/能力目录（`providers.yaml`）的可选拆分：

- 设置非空环境变量 `CAPGATE_PROVIDERS_FILE` 时，优先从该路径加载 `upstreams`、`mcp_upstreams` 与 `capabilities`（覆盖主配置中的 `providers_file` 与内联目录段，便于 Compose 挂载本地 `providers.local.yaml`）。
- 仅在主配置 YAML 中设置 `providers_file`（相对路径按主配置文件所在目录解析）时，加载对应目录文件，并拒绝主配置同时内联定义 `upstreams`/`mcp_upstreams`/`capabilities` 的二义性配置。
- 两者均未设置时保持单文件 YAML 行为不变。

每项能力至少有一个候选，启动时校验引用、URL、元数据边界和候选的协议种类。Chat 能力使用 `chat` 或 `responses` 上游，embedding 能力使用 `embedding` 上游，rerank 能力使用 `rerank` 上游；`GET /v1/models` 统一返回结构化能力元数据（`kind`、`native_endpoints` 及可选 `metadata` 字段）。声明 `api_key_env` 时，网关从环境变量读取密钥；自建无鉴权服务不设 `api_key_env`，网关不发 `Authorization`。

`embed-default` 与 `rerank-default` 均访问自建 BGE 服务（默认同一宿主机端口 `18080/v1`，分别对应 `BAAI/bge-m3` 与 `BAAI/bge-reranker-v2-m3`）。`/v1/rerank` 复用候选回退、上游并发槽与账本。上游成功响应必须包含非空 `results` 数组，长度受文档数和可选的 `top_n` 限制。每个 `index` 在文档范围内且唯一，每个 `relevance_score` 为有限数值。网关完成校验后才提交响应。损坏响应触发回退，最后一次尝试仍收到损坏响应时返回 502 `upstream_error`。

v1.1 引入微单位计费（`int64`，1 主单位 = `1,000,000` 微单位，避免浮点误差），配置形状见 [渠道与能力目录示例](../providers.example.yaml)，计费与校验逻辑见 [费率计算](../internal/pricing/pricing.go)。

计费契约

- **费率配置**。能力可配置 `price`。币种使用大写 ISO 4217 代码，金额为 `0..2^53 - 1` 的整数微单位。按次计费要求 `per_call` 为正且独立配置，成功时计一次。按 token 计费至少声明一项费率，缓存输入费率缺省时沿用普通输入费率，其余未配置的 token 费率按 0 处理。
- **Token 计量**。普通输入量为 `max(input - cached, 0)`。普通输入、缓存输入和总输出分别乘以对应的每百万 token 费率，累加后除以 `1,000,000`，整笔向上取整至微单位。`reasoning_tokens` 单独计量，已包含在总输出中。
- **价格版本锁定**。请求开始时锁定同一能力的费率快照，所有候选和请求结束时的计费沿用这份快照。
- **终态费用**。零次尝试记 `cost = 0`。发生回退时，以最终成功的尝试计费。尝试失败或断流、缺少计算所需的用量、能力未配置费率时，`cost` 留空。已报告的用量可随终态记录。v1.2 通过预留额接入未知费用的结算。
- **金额边界**。乘积与总和使用 128 位整数，最终费用须在 Redis Lua 的安全整数范围 `0..2^53 - 1` 内。超限时保留请求和尝试终态，`cost` 留空并记录计算错误。

### 6.2 MCP [v1.0；按套餐过滤 v1.1；诊断与任务查询 v1.3；远程聚合与按需懒加载 v1.4]

[网关入口](../internal/server/mcp.go) 用官方 SDK 提供无状态 Streamable HTTP。每个 POST 创建临时会话，工具响应使用 `application/json`。v1.0 附带五个知识库工具，见 §6.4；v1.1 起按 `Plan + kb_grants` 过滤 `tools/list` 并在 `tools/call` 再次验权；v1.3 补充 `get_job_status` 并在 `search_knowledge` 透出紧凑检索诊断；v1.4 补齐 HTTP 多格式上传服务端指引、异常态单行检索漏斗提示与轻量通用 Prompt `kb_usage_guide`，并接入无状态远程 Streamable HTTP MCP 聚合、按需懒加载与按次计费闭环。

- POST 需要 `Content-Type: application/json`，`Accept` 同时包含 `application/json` 与 `text/event-stream`。缺少前者返回 415，`Accept` 不完整返回 400。GET、DELETE 返回 405。SDK 保持默认的 DNS rebinding 防护，本机可通过 `127.0.0.1` 或 `localhost` 连接。
- **无状态远程 MCP 聚合（`internal/mcproxy` + `mcp_upstreams`）**：
  - 顶层 `mcp_upstreams` 配置 `id`（仅 `[a-z0-9_-]`、不含 `__` 且不以 `_` 结尾，确保 `<upstream_id>__<remote_tool>` 切分无歧义）、`url`（`http://` / `https://`，配置最终端点，禁止 userinfo 与 fragment）、可选 `api_key_env`、`timeout`（默认 `30s`，上限 `5m`）、`max_response_bytes`（默认 `2 MiB`，上限 `32 MiB`）、`catalog_ttl`（默认 `5m`，上限 `24h`）与可选 `price`（仅允许 `per_call`）。
  - 仅支持无状态远程 Streamable HTTP：自定义 `RoundTripper` 仅向该上游发送配置的 `api_key_env` 凭证与当前请求的 `X-Trace-Id`，拒绝全部 HTTP 重定向（既防止跨源凭证外泄也防止同源 `307`/`308` 静默重放 `tools/call`），握手或调用任一步骤遇 `Mcp-Session-Id` 有状态响应或 `NeedsInput()` 反向交互立即拒绝；响应体在交付 SDK 前按 `Content-Length` 与 `max_response_bytes + 1` 完成有界整包缓冲并显式报错（同时覆盖分块 JSON 与 SSE 尾部超限，避免截断伪装为 EOF）。
  - 每个上游复用 `http.Client` 与可重建的 `mcp.ClientSession`（`DisableStandaloneSSE: true`、`MaxRetries: -1`、禁用 `MultiRoundTrip` 自动重试），初始化与目录刷新带独立超时；单次请求超时/取消不破坏共享会话，仅会话级故障异步摘除并在下一次调用前重建，**绝不自动重放已发出的 `tools/call`**。`ListTools` 按调用方套餐已授权上游过滤后通过短生命周期发现会话全分页拉取（设页数/工具数/字节上限，绕开 SDK 跨刷新 `toolsCache` 保留）配合 `singleflight` + `catalog_ttl` 快照缓存与失败短退避，单上游故障局部降级不影响内置 KB 工具与其他健康上游；工具按 `<upstream_id>__<remote_tool>` 命名空间化并保持字典序稳定。
- **多租户精确鉴权与按需懒加载（`mcp.on_demand_threshold`）**：
  - 内置 KB 工具始终在 `tools/list` 直出；远程工具 `<upstream_id>__<remote_tool>` 按 `plan.capabilities` 精确匹配放行（无需 KB grant），鉴权先于上游存在性检查以防跨租户探测。
  - 暴露模式受请求头 `X-MCP-Exposure`（`deferred` | `full`，大小写不敏感；非法非空值返回 HTTP `400`）与 `mcp.on_demand_threshold`（默认 `10`，`0` 关闭自动折叠）控制：当已授权远程工具数 `>= 1` 且请求携带 `deferred`（或未设头且授权数 `> threshold`）时，`tools/list` 以 `find_tools` + `call_tool` 替代 N 个远程工具的完整 schema，并在 `initialize` / `server/discover` 的 `Instructions` 中提示使用 `find_tools` / `call_tool`；携带 `full` 时强制全量直出；按需模式下仍兼容直接调用 `<upstream_id>__<remote_tool>`。
  - `find_tools {query?, upstream?}` 零账本行、零消费者并发槽，仅在当前消费者已授权远程工具子集内按名称/描述打分检索（返回前 5 个完整 `inputSchema` + 最多 15 个名称与首句摘要；空 `query` 列出全部已授权远程工具），其工具描述内嵌长度有界（≤ 1200 字符）的当前消费者已授权上游摘要，绝不泄露其他租户的上游或工具名。
  - `call_tool {name, arguments?}` 接受 JSON 对象、空/`null` 或字符串化 JSON 对象参数，拒绝内置 KB 工具与元数据工具，经与直调完全一致的精确鉴权、并发准入、`per_call` 计费、单次调用与 Trace/指标管线执行，并将账本 `capability`、`attempts`、`observe` 与 Prometheus 指标归因到真实 `<upstream_id>__<remote_tool>`（Prometheus 指标维度收敛为已配置 `upstream` 与固定 `status` 枚举，细粒度工具名留存于 Trace 与账本）。
- **付费远程工具账本与结算**：接入 Redis 时走 `StartAdmitting(ProtocolMCP, kind="tool", reserved_amount=per_call)` → `admission.Admit`（仅占一次消费者并发槽，余额不足返回 `insufficient_balance`）→ `PromoteToRunning` → 单次远程 `CallTool` → 仅实际派发至上游时写入 1 条真实 MCP `attempt`；仅确认成功（`!IsError && !NeedsInput()`）且 PG 终态 + Outbox 事务提交成功（并赢得终态所有权）后才向客户端返回成功结果（仅终态赢家执行 `admission.Complete`）；落账失败或输掉终态竞争时返回明确未确认错误（不重放上游）；失败、`IsError`、超时、客户端断连取消或超龄 `running` `Sweep` 一律走零费用释放并清理 Redis `p:<rid>`。
- 接收中间件只为实际工具执行申请消费者并发槽并建账；在支持 JSON-RPC 批处理的协议版本（`2025-03-26`；`2025-06-18` 及之后版本按规范由 SDK 传输层返回 HTTP 400）下，单次 HTTP POST 批处理多个 `tools/call` 时，每次调用分配独立请求 ID 与 `tool_call_id` 关联（不共用同一 HTTP 头导致错绑）。SDK 协议错误和工具结果的 `isError` 均参与终态判定。参数与文档版本错误记为 `rejected`，服务故障或 RPC 超时记为 `upstream_failed`，客户端取消传播至工具时记为 `client_canceled`。`tools/list`、`prompts/list`、`prompts/get` 与 `find_tools` 均不创建账本记录、不占用消费者并发槽。
- `kb_usage_guide` 在单请求会话构造与接收中间件 `prompts/get` 复用同一授权谓词（要求具备 KB `read` 授权且套餐包含至少一个授权 KB 读工具：`search_knowledge`、`grep_knowledge`、`read_document`、`list_knowledge`），未授权时不在 `prompts/list` 暴露且直接按名调用 `prompts/get` 返回 JSON-RPC `-32602` 错误，且返回的指引仅列出该消费者实际已授权的工具，避免跨租户泄漏与越权绕过。
- `PropagateRequestCancellation` 自 MCP 协议 `2026-07-28` 起由 SDK 传播 HTTP 断连；远程 MCP `tools/call` 执行额外显式桥接原始 HTTP 请求的取消与截止时间（并在结算判定前同步复核原始 HTTP 上下文），确保 `2025-03-26` / `2025-06-18` / `2025-11-25` 等旧协议版本在客户端断连时即时取消在途上游调用并按零费用释放；目录发现的共享刷新使用网关 `baseCtx` 与上游独立超时，单客户端断连仅结束本次等待而不中断供其他调用方复用的 `singleflight` 刷新；知识库工具旧协议调用依靠 15 秒 gRPC deadline 结束。

pi 1.5.2 和 Codex CLI 0.171.0 使用独立配置及 Bearer 认证连接 go-sdk v1.8.0。两端的 `initialize`、`tools/list`、`tools/call` 均返回 200，`notifications/initialized` 返回 202。pi 探测 GET 时收到 405，随后继续使用 POST。

| 客户端 | MCP 协议版本 | POST Accept |
| --- | --- | --- |
| pi 1.5.2 | `2025-11-25` | `application/json, text/event-stream` |
| Codex CLI 0.171.0 | `2025-06-18` | `text/event-stream, application/json` |

### 6.3 知识库服务：边界与通信 [入库 0.4.0，检索 v1.0，多租户委托 v1.1，三段重排与诊断 v1.3]

知识库是独立的 Python 服务，使用 `grpc.aio` 接收网关调用，使用 `psycopg` 访问自己的 `kb` schema（不跨 schema 访问 `capgate.*`）。两个服务使用独立的连接串，Compose 中连接同一个 ParadeDB 实例。

| 方向 | 通信与鉴权 |
| --- | --- |
| 网关 → 知识库 | 内网 gRPC（unary 与流式上传），服务端拦截器校验 Bearer 内部服务令牌与 metadata `x-delegation` 单跳 EdDSA 委托令牌（同时覆盖 unary 与流式上传独立 context）；全部业务 RPC 按显式 ACL 执行项目与读写隔离；健康检查仅校验服务凭据 |
| 知识库 → 网关 | 经 `/v1/embeddings` 与 `/v1/rerank` 回调，强制双凭据（服务凭证 + `X-On-Behalf-Of` 委托令牌） |

网关与知识库共用一份契约生成 Go 和 Python 绑定。上传走客户端流，首帧传元数据，随后传文件字节。知识库将文件与任务持久化后返回 `job_id`，worker 使用该任务的父请求 ID（v1.1 起含持久化 24h 委托令牌）回调网关，回调遇 401/403 立即将任务标为 `failed`（不退避重试）并提示可重提。健康检查使用内部服务令牌，知识库能查询已迁移的文档表时返回 `SERVING`。参见 [gRPC 契约](../proto/knowledge/v1/knowledge.proto)、[服务端拦截器与健康检查](../kb/kb_service/server.py)、[知识库认证与 ACL](../kb/kb_service/auth.py)及 [运行配置](../README.md#运行)。

| 消息 | 字段与语义 |
| --- | --- |
| `SearchRequest` | `query` 是查询正文，`scope` 与 `tags` 按第 6.6 节过滤，`top_k` 缺省为 8（1–20），`parent_request_id` 用于回调归属。 |
| `SearchResponse` | `results` 是按排名返回的装载段落，`reranked` 标记是否经过重排；v1.3 增加紧凑 `SearchDiagnostics`（`bm25_hits`、`vec_hits`、`fused_hits`、`reranked`、`degrade_reason`）。 |
| `SearchResult` | `chunk` 复用 `DocumentChunk` 表示整段，包含 `uri`、`heading_path`、`text`、`page_start`/`page_end`、`chunk_start`/`chunk_end`、`hit_chunk`、`score`、`truncated`、`version_seq`。 |
| `GrepRequest` / `GrepResponse` | 字面或简单正则匹配，最多 50 条，含 `uri`、`hit_chunk`、`line`、`version_seq`。 |
| `ReadRequest` / `ReadResponse` | 无片段 `uri`、`from_chunk`、`max_chars`、可选 `version_seq`（过期返回 `FAILED_PRECONDITION`）与可选 `outline` 标志（为 `true` 时在统一检索 `deadline` 与 `statement_timeout` 约束下通过单条只读窗口 SQL 聚合连续 `heading_path` 返回章节到块/页码区间的 `OutlineEntry` 列表，单页上限 200 条 / 256 KiB 并以 `next_chunk` + `version_seq` 续读，零数据库迁移）。 |

Search 和 Grep 的 RPC `uri` 均为无片段的文档 URI。网关用零基 `hit_chunk` 拼出模型引用 `kb://<path>#chunk-N`。v1.0 网关为检索类调用设置 15 秒时限，知识库换算为单调时钟总 deadline 统一约束 HTTP 回调、退避与数据库查询。

### 6.4 工具设计 [v1.0；任务查询与结构化诊断 v1.3]

工具按 Agent 的使用方式设计：MCP 服务端通过 `ServerOptions.Instructions` 明确 L0（`list_knowledge`）→ 搜索/精确查（`search_knowledge`/`grep_knowledge`）→ L1（`read_document(outline=true)`）→ L2（`read_document` 分块读取）的渐进披露工作流、`kb://<path>#chunk-N` 原样引用契约，以及使用同一 Bearer API Key 通过 `POST /api/kb/documents`（`multipart/form-data`，字段 `path`、`file` 与可选重复 `tags`）上传 ≤ 30 MiB 本地 PDF/HTML/MD/TXT（`save_knowledge` Markdown 写入保持 ≤ 10 MiB）并以 `get_job_status`（或 `GET /api/kb/jobs/:id`）轮询入库状态的指引；只读工具显式声明 `ReadOnlyHint=true`、`DestructiveHint=false`、`IdempotentHint=true`、`OpenWorldHint=false`；文本通道保持紧凑，结构化数据经 `structuredContent` 提供给观测与评测；返回量有上限并提示续读方式；报错给出下一步可执行建议。具体响应格式以 [MCP 工具实现](../internal/server/mcp_tools.go) 为准。

| 工具 | 版本 | 参数 | 返回与适用场景 |
| --- | --- | --- | --- |
| `search_knowledge` | v1.0 | `query`，可选 `scope`、`tags`、`top_k`（1–20，默认 8） | 装载段落及命中块引用、分数、截断状态；语义检索首选入口 |
| `grep_knowledge` | v1.0 | `pattern`，可选 `scope`、`regex`（默认 `false`） | 命中行及块引用（最多 50 条）；错误码、命令名、配置项等精确标识 |
| `read_document` | v1.0 | `uri`（可带 `#chunk-N`），可选 `from_chunk`、`max_chars`（默认 4000）、`version_seq`、`outline`（默认 `false`） | `outline=true` 返回章节大纲与块/页码区间（L1，不计入已交付正文证据）；默认返回连续整块及 `next_chunk`（L2） |
| `list_knowledge` | v1.0 | 可选 `prefix`、`tags` | 直接子目录（由可见文档推导）与文档元数据；确定后续 `scope` |
| `save_knowledge` | v1.0 | `path`、`content`（Markdown），可选 `tags` | `job_id`；异步入库，同路径写入生成新版本 |
| `get_job_status` | v1.3 | `job_id` | 复用 `GetJob` RPC（经 version/document 校项目与权限），同时覆盖 `save_knowledge` 与 HTTP `POST /api/kb/documents` 提交的入库任务状态查询 |

`search_knowledge` 的**紧凑诊断与异常提示**契约：
- **给模型的 `text` 通道**：健康态（`len(results) > 0 && bm25 > 0 && vec > 0 && reranked`）输出保持原样零噪音，不向 Agent 暴露底层检索超参旋钮；仅在异常态（`len(results) == 0 || bm25 == 0 || vec == 0 || !reranked`）于文本末尾追加单行 `[search_diagnostics: bm25=%d vec=%d fused=%d reranked=%t degrade=%s]`（空 `degrade` 规范化为 `none`，与指标标签约定一致）。
- **给观测与评测的 `structuredContent` + 旁路表通道**：记录紧凑检索漏斗（`bm25_hits`、`vec_hits`、`fused_hits`、`reranked`、`degrade_reason`）与交付引用区间；健康态与异常态均保持 `structuredContent` 字节级不变。

**轻量通用 Prompt `kb_usage_guide`**：仅注册 1 个面向通用知识库 RAG 的轻量 Prompt，涵盖各内置 KB 读工具分工（含 `read_document(outline=true)` 与 `version_seq` 续读、`get_job_status`）、`kb://<path>#chunk-N` 引用规范及 4 行异常回退清单（`bm25=0`、`results=0`、`reranked=false`、`truncated=true`）；仅当消费者同时具备 KB `write` 授权时附加 1 句写入/HTTP `POST /api/kb/documents` 上传提示（未授权 `save_knowledge` 能力时仅提示 HTTP 上传，不诱导调用未授权工具）。

### 6.5 入库 [0.4.0；MCP 写入 v1.0；写授权 v1.1]

HTTP 文档上传接口（`/api/kb/documents`）与 MCP `save_knowledge` 共用同一 gRPC `CreateDocument` 上传流。系统在暂存文件与写库前校验写路径授权，强制使用验签后的 `consumer_id` 作为 `created_by`，并将 24 小时入库委托令牌持久化到 `kb.ingest_jobs.delegation`；**同路径覆写上传（含已软删除文档）默认沿用旧标签，待发布的新标签暂存于 `kb.document_versions.pending_tags`（[迁移 00005](../kb/migrations/00005_version_pending_tags.sql)），不在新版本仍为 `pending`/`indexing` 时提前改写旧生效版本的 `tags` 或清除 `deleted_at`**，仅在新版本发布或重复跳过推进发布序号时原子写入 `tags` 并清除早于该版本的 `deleted_at`。入库流程（上传与版本分配、租约领取与重试、去重、子进程隔离解析、按标题切块、分批 embedding、原子发布、软删除与延后清理）以 [文档 RPC](../kb/kb_service/documents.py)、[任务状态](../kb/kb_service/jobs.py)、[worker](../kb/kb_service/worker.py) 与 [清理任务](../kb/kb_service/cleanup.py) 为准。

### 6.6 检索与装载 [v1.0；BM25 修复与三段重排 v1.3]

0.4.0 提供向量与关键词索引，v1.0 实现混合检索、Grep、同标题邻块扩展与字符预算装载，参见 [检索实现](../kb/kb_service/retrieval.py)。

**显式可见文档谓词 [v1.1]**：
- 取消固定 `default` 项目，所有读 RPC（`Search`、`Grep`、`Read`、`List`、`GetJob`）共用 [认证与 ACL](../kb/kb_service/auth.py) 中的同一份显式可见性谓词（`GetJob` 对具备读权限或写路径权限的调用方放行，跨项目一律返回 `NOT_FOUND`）；
- 授权显式区分三态：**无限制**（`unrestricted`）、**显式允许集**（`explicit`）、**拒绝全部**（`deny_all`）；多条 `kb_grants` 保留 `(prefix, tags)` 配对取并集（OR，非 `/` 结尾前缀精确匹配、以 `/` 结尾用 `starts_with` 防止前缀穿越），再与 `project_id` 及用户请求自带的 `scope`/`tags` 取交集（AND），彻底杜绝“授权标签与请求标签求交为空数组后，SQL 因 `cardinality=0` 放行全库”的越权漏洞；`Search` 在 `deny_all` 时直接返回空结果而不发起 embedding 回调；`List` 的子目录名亦仅从可见文档集合推导。

**BM25 OR 召回修复与三段短事务重排 [v1.3]**：
- **BM25 修复**：将全词合取 `&&&` 改为 `|||`（OR 匹配），并在 `pdb.tokenize_jieba` 之后通过精简中英文停用词表过滤纯虚词噪音，避免自然语言问句或跨语种查询导致 BM25 归零（见 [检索实现](../kb/kb_service/retrieval.py)）；先不修改既有索引迁移。
- **三段短事务（避免外部 HTTP 占用 DB 快照，且重排作用于 RRF Top-30 而非截断后的 `top_k`）**：
  1. **短事务 1（`REPEATABLE READ, READ ONLY`）**：按显式 ACL 谓词完成 BM25(50) + 向量(50) 两路召回，按双路无量纲共识度平滑加权 BM25 的 RRF 融合（稀疏精确命中与向量单路降级保持 BM25 满权）取前 30 候选及其正文后立即结束事务释放连接；
  2. **事务外**：携带同一总 `deadline`、父请求 ID 与委托令牌经 [重排客户端](../kb/kb_service/rerank.py) 调用网关 `/v1/rerank`（拼接非空有效文档标题 `COALESCE(NULLIF(d.title, ''), d.path)` + `heading_path` + `text`，与入库 embedding 格式同构；成功重排时 `SearchResult.score` 输出重排 `relevance_score` 保持与结果顺序单调一致，未配置、超时、4xx 或 5xx 自动降级回 RRF 顺序与 RRF 分数并在 `SearchDiagnostics.degrade_reason` 记录降级原因）；
  3. **短事务 2（`REPEATABLE READ, READ ONLY`）**：按候选 `version_id` 复核仍为 `active_version_id` 且仍满足显式 ACL（外部调用期间已切版、软删或权限收窄的候选丢弃），随后执行同版本同标题（`_same_section`）约束下的邻块扩展、span 去重合并与重叠字符预算抵扣，确保跨标题相邻块不会被误合并或误扣预算。
- **范围克制**：不按目录前缀写死多域静态路由策略，也不向 Agent 暴露底层检索旋钮；后续是否按需补充索引子词列或查询参数，由实际小样本归因驱动。

**连接池、HTTP 复用与 BM25 并行策略**：
- **双连接池与生命周期归属**：[KB 服务端](../kb/kb_service/server.py) 独立托管 `search_pool` 与 `worker_pool` 两个 `psycopg_pool.AsyncConnectionPool`（`open=False` 延迟打开，服务启动时 `open(wait=True)`，停机时先排空 gRPC 再关闭池与客户端），将在线读检索与后台入库写入的连接预算隔离；[清理任务](../kb/kb_service/cleanup.py) 保持独立短直连。所有借池读写统一使用显式 `async with pool.connection(timeout=...) as db, db.transaction():`，外部 Embedding/Rerank HTTP 调用严格位于 DB 上下文之外，池耗尽（`PoolTimeout`）与连接故障在 RPC 边界映射为 gRPC `UNAVAILABLE`。
- **共享 HTTP 客户端与事务级 BM25 并行控制**：[文档 RPC](../kb/kb_service/documents.py) 在 `Knowledge` 生命周期内复用单个 `httpx.AsyncClient`（停机时 `aclose()`）避免每次检索重建连接；[检索实现](../kb/kb_service/retrieval.py) 按 `KB_BM25_MAX_PARALLEL_WORKERS`（默认值与范围见 [配置](../kb/kb_service/config.py)）决定是否在 BM25 召回事务内通过参数化 `set_config('max_parallel_workers_per_gather', %s, true)` 限制并行工作进程，默认 `-1` 保持 PostgreSQL 原配置，且 `SET LOCAL` 随事务结束自动回退不污染连接池。

## 7. 数据模型

构造候选上游正文失败时返回 400，请求终态为 `rejected`；账本仍保留先前实际尝试。全部候选因容量满被跳过时返回 429，attempt 列表为空。请求层映射由 [Outcome.RequestStatus](../internal/call/call.go) 负责，Attempt.Terminal 维护传输结果词汇。入口解析或路由失败在创建账本前返回。

requests.protocol_in 记录客户端入口协议，attempts.protocol_out 记录该次尝试的上游协议；同协议路径二者相同，跨协议路径二者不同。字段由 [账本写入](../internal/ledger/ledger.go) 维护，通过 [请求详情接口](../internal/admin/admin.go) 读取。

一个 PostgreSQL 实例，`capgate` schema 归网关和 worker 写。迁移用纯 SQL，执行方式和改表规则见第 7.2 节。

各表的引入版本：v1.0 有 `projects`、`consumers`（只有默认行和 `svc:kb`）、`requests`、`attempts`，以及全部 `kb` 表；v1.1 加 `plans`、`api_keys`、`kb_grants` 及 `requests` 的 `cached_tokens`/`reasoning_tokens`/`tool_call_id`；v1.2 加 `wallets`、`wallet_entries`、`outbox`、`usage_daily`、`processed_events`（历史 `dlq_messages` 表由 `migrations/00009_drop_dlq_messages.sql` 移除）；v1.3 加独立旁路表 `request_observations`。归属列（`project_id`、`consumer_id`）从 v1.0 起就在，加身份时不需要改表。

基础表 `projects`、`consumers` 与默认行定义见 [初始化迁移](../migrations/00001_init.sql)。[多租户迁移](../migrations/00004_auth_plans_grants.sql)创建套餐、API Key 和文档授权表，回填默认消费者套餐并为 `plan_id` 建立外键与必填约束，同时预留请求计费与工具调用列。默认套餐覆盖示例配置的模型能力和内置 MCP 工具，服务套餐包含默认 embedding。文档授权由管理员显式签发。

API Key 明文仅在签发时返回，数据库保存 SHA-256 摘要和供识别的前缀。文档授权每行保留 `(prefix, tag)` 配对语义，读授权多条取 OR 再与用户筛选取 AND，写授权只使用路径前缀。全 RPC 权检消费这些授权（§10.3）。

请求与尝试表见 [请求迁移](../migrations/00002_requests.sql)。0.4.0 的上传账本以 `kind=ingest` 记录任务提交结果。知识库的 embedding 子请求通过 `parent_request_id` 关联上传请求，`caller_id` 写 `svc:kb`，项目与消费者继承父请求。普通请求的 `caller_id` 取消费者 ID。按父请求读取直接子请求使用 [父请求索引](../migrations/00003_requests_parent_index.sql)。`cost` 随请求终态写入，计费契约见 [模型](#61-模型-v10rerank-与微单位计费-v11)。`reserved_amount` 供 v1.2 预留与结算使用。`trace_id` 优先取 `X-Trace-Id`，缺省时兼容解析 W3C `traceparent`。

`requests.status` 在 v1.0 使用 `running | ok | rejected | upstream_failed | broken_after_output | client_canceled | abandoned`，v1.2 起新增 `admitting` 区分“正在申请准入”与“已获准发上游”；`attempts.outcome` 使用 `ok | retryable_error | fatal_error | timeout | broken_after_output | canceled`。`Finish` 与 `Sweep` 事务首句均按预期前态执行 `UPDATE capgate.requests ... WHERE id = $1 AND status = <预期前态> RETURNING ...`，仅赢家继续写入 `attempts` 并同事务插入 `capgate.outbox`（正常用量/扣费事件或零费用/准入中断的 `release` 释放意图事件），输家立即退出或回滚，杜绝双算与脏尝试；实现见 [账本写入](../internal/ledger/ledger.go)、[条件更新 SQL](../internal/ledger/queries.go) 与 [异步结算装配](../internal/settlement/settlement.go)。

钱包表 `capgate.wallets`、不可变流水表 `capgate.wallet_entries`、存量消费者 `0` 余额回填与两段态清扫部分索引定义见 [钱包迁移](../migrations/00005_wallets.sql)，幂等充值、流水扣费与账实不变量校验见 [钱包包](../internal/wallet/wallet.go)。新建消费者在 [管理写入](../internal/admin/access.go) 同一事务内初始化 `0` 余额钱包。`capgate.wallet_entries` 按 `request_id` 唯一保证单请求至多扣费一次，按 `(consumer_id, idempotency_key)` 唯一保证充值幂等。

事务发件箱表 `capgate.outbox`（带未发布部分索引 `gw_outbox_unpublished_idx`）、日汇总表 `capgate.usage_daily`、非幂等消费去重表 `capgate.processed_events` 以及权益单调序号 `capgate.entitlement_epoch_seq` 与 `consumers`/`plans` 的 `entitlement_epoch` 列定义见 [Outbox 与日汇总迁移](../migrations/00006_outbox_rollup.sql)；历史 `capgate.dlq_messages` 表由 [删除死信表迁移](../migrations/00009_drop_dlq_messages.sql) 移除；`capgate.usage_daily` 的 5 个可累加 AI 观测维度列（`cached_tokens`、`reasoning_tokens`、`rerouted_calls`、`first_output_ms_sum`、`first_output_samples`，均 `BIGINT NOT NULL DEFAULT 0`）由 [日汇总 AI 观测维度迁移](../migrations/00010_usage_daily_ai_metrics.sql) 追加（升级前存量行的 5 列以 `0` 作为基线）。

旁路观测摘要表 `capgate.request_observations` 及内置默认套餐补齐 `get_job_status` 定义见 [旁路观测迁移](../migrations/00007_request_observations.sql)；请求结束后的最佳努力写入、流式 `kb://` 引用提取与 Trace 聚合实现见 [旁路观测包](../internal/observe/observe.go)、[引用提取器](../internal/observe/citation.go) 与 [Trace 聚合](../internal/observe/trace.go)，管理查询入口见 [只读管理接口](../internal/admin/admin.go)（`GET /admin/traces/{trace_id}`）。

账本只记元数据、token 数、金额与结构化引用句柄，不存提示词、回答正文与工具完整参数。

**`/v1 × /mcp` 联合观测闭环 [v1.3]**：
- **工具交付与远程调用记录**：每次 KB 工具调用（含单 POST 批处理）写入 `(project, request_id, tool_call_id, path, version, delivered_range, truncated)` 及 `SearchDiagnostics` 漏斗摘要；每次授权远程 MCP 工具调用写入 `kind="mcp_tool"` 元数据摘要（`tool_call_id`、`upstream`、`tool`、`status`、`duration_ms`，不含参数与返回体），均以网关已发出层为诚实口径（不依赖外部客户端额外上报）。
- **引用可追溯提取**：复用 Chat/Responses 解码出的可见文本事件（流式与非流式共用同一提取器，每个 candidate 独立收集，仅发布最终交付候选，排除 reasoning、工具参数与失败回退候选），兼容含空格合法路径，优先与本次 Trace 此前已交付的规范 `kb://` 句柄匹配，细分状态为 `精确到块 / 仅文档 / 未交付`。纯代码聚合计算**引用可追溯率 / 未交付引用率**、重复检索次数与按角色拆分的端到端成本（`llm_cost`、`tool_cost`、检索工具父请求下的 `retrieval_subcall_cost` 与入库/保存父请求下的 `ingest_subcall_cost`，无父请求的独立 `/v1/embeddings` 与 `/v1/rerank` 仅计入 `total_cost`），不将句柄比对夸大为事实幻觉判定。
- **缓存命中观测**：按实际交付的 `candidate/model` 统计供应商报告的 `cached_tokens` 命中率与字段缺失率（不做输入桶构成估算）。

完整异步结算流程的写入时机：

- 准入前插入 `requests(admitting, reserved_amount)`；Redis 明确拒绝时即时以 `admitting` 抢终态记 `rejected`（收费 0，未写预留则无需出站）；Redis 准入异常（结果未知）时记 `rejected` 并在 `reserved_amount > 0` 时同事务写 `event_type="release"` 释放意图。
- Redis 准入成功后条件更新 `admitting → running`，仅赢家允许发上游；若 `PromoteToRunning` 失败，尝试同事务记 `rejected` 并写 `event_type="release"` 释放意图（同时最佳努力立即清理 Redis 预留；若 PG 不可用则留待 `admitting` 超时清扫兜底）；若 `Sweep` 已赢则释放预留停止。
- 请求结束时在事务首句以 `running` 抢终态，仅赢家插入 `attempts` 并同事务插入 `usage.v1` outbox 事件（正费用或正常完成/上报用量为 `usage`，失败/取消等零费用终态且 `reserved_amount > 0` 为 `release` 释放意图）。

清扫任务（由 [cmd/worker](../cmd/worker/main.go) 独占运行，经 [SweepWithAdvisoryLock](../internal/ledger/ledger.go) 在独立连接上以 `pg_try_advisory_lock` 防多实例重扫）：
- 超时 `admitting` 行按 `admitting` 抢终态，收费 0，当 `reserved_amount > 0` 时同事务写 `event_type="release"` 释放意图（并最佳努力立即核销 Redis `p:<rid>`）；
- 开始时间早于“最长请求时长 + 落账宽限”的 `running` 行按 `running` 抢终态标为 `abandoned`：模型/向量/重排请求按预留额写入用量事件并核销 Redis 挂起项；`kind='tool'` 远程工具请求统一按零费用释放（`cost = 0`，写入 `event_type="release"` 释放意图并清理 Redis `p:<rid>`），不扣减钱包。

### 7.1 `kb` schema [0.4.0]

表结构以 [初始化迁移](../kb/migrations/00001_init.sql)、[入库迁移](../kb/migrations/00002_ingest_source_type.sql)、[PDF 扫描页数迁移](../kb/migrations/00003_scanned_page_count.sql)、[块重叠长度迁移](../kb/migrations/00004_chunk_overlap.sql)与 [版本待发布标签迁移](../kb/migrations/00005_version_pending_tags.sql)为准。

- `documents` 以项目与路径标识文档。检索只看 `active_version_id` 指向的版本，并排除已软删除的文档。
- `document_versions` 记录原文件位置、内容摘要、解析类型、向量模型与可选待发布标签 `pending_tags`（覆写上传在 `pending`/`indexing` 期不提前改写 `documents.tags` 或 `deleted_at`）。PDF 版本另记录扫描页数。每个文档按版本序号递增，发布序号保护生效指针。
- `chunks` 按 `ord` 记录块序号。`heading_path` 保留标题路径，可空的 `page_start`、`page_end` 保留 PDF 页码。[块重叠长度](../kb/migrations/00004_chunk_overlap.sql) 记录每块开头与前一块共享的字符数（检索与 Grep 读取时统一 `COALESCE(overlap_chars, 0)`），用于合并正文与还原原文行。正文使用 jieba 分词的 BM25 索引，向量使用余弦距离的 HNSW 索引。向量列固定为 1024 维，与 BGE-M3 一致。更换为不同维度的模型需要追加迁移。
- `ingest_jobs.state` 是任务状态的唯一来源。任务以 `parent_request_id` 关联上传请求，同时在 `delegation` 列持久化 24h 入库委托令牌，回调产生的子请求沿用这两项关联。领取次数同时标识当前尝试。

### 7.2 迁移与表结构演进 [v1.0]

[Compose](../deploy/docker-compose.yml) 的一次性迁移容器与本地 `mise run db:migrate` 共用 [迁移脚本](../deploy/migrate.sh)。脚本依次执行网关和知识库的 SQL 迁移，各自使用独立的连接串和版本表。扩展与索引由 [知识库迁移](../kb/migrations/00001_init.sql)定义。

- **文件**：按递增编号命名，例如 `00001_init.sql`，文件里用 `-- +goose Up` 标出要执行的语句。只写 Up；撤销一次改动也写成一个新的迁移。
- **执行入口**：`capgate` 与 `kb` 两套迁移成功后才启动，服务进程启动时只使用已迁移的表。集成测试在临时 ParadeDB 实例上执行对应的迁移。
- **事务**：goose 把每个迁移文件放在一个事务里执行，失败时整个文件回滚。需要 `CREATE INDEX CONCURRENTLY` 的迁移单独成一个文件，并在开头标 `-- +goose NO TRANSACTION`。
- **基础数据**：默认项目 `default`、默认用户 `me` 和服务身份 `svc:kb` 由迁移插入，任何环境里都存在。开发和演示用的数据由单独的种子脚本写入。

改表规则：

1. 合并进 main 的迁移文件不再修改、删除或改名，改表一律追加新文件。CI 对比 PR 和 base 分支，PR 改动了 base 上已有的迁移文件就失败。这样任何时刻留下的旧库，都能顺着文件升级到最新结构。
2. 还没有需要保留的数据时（v1.0 开发期），开发库可以随时 `docker compose down -v` 后重新迁移，规则 1 照样执行。
3. 有需要保留的数据之后，按改动类型处理。v1.3 起滚动升级期间新旧两版代码同时在跑，每个迁移都要让上一版代码继续可用：

   | 改动 | 做法 |
   | --- | --- |
   | 新建表、加可空列、加带默认值的列 | 一个迁移完成，上一版代码不受影响 |
   | 给已有数据的大表加索引 | 单独一个 `NO TRANSACTION` 迁移，用 `CREATE INDEX CONCURRENTLY`，建索引期间不锁写入 |
   | 加 `NOT NULL` 或唯一约束 | 先回填并查出违例数据处理掉，再加约束 |
   | 改列名、改类型、拆表、删列 | 分版本完成：先加新结构，代码同时写新旧两处；迁移回填旧数据；代码改读新结构；下一个版本再删旧结构 |

4. 升级有数据的库之前先 `pg_dump` 备份。届时 CI 增加一项升级测试：用上一个 tag 的迁移建库并写入种子数据，再执行当前的全部迁移，然后跑集成测试。

## 8. Redis [v1.2]

Redis 存跨实例共享、会过期、可从 PG 重建的派生状态；PG 存事实。部署层面禁止钱包键独立淘汰（`noeviction`），任何分歧以 PG 为准修正。可选配置段与超时/租约参数见 [配置示例](../config.example.yaml) 与 [配置校验](../internal/config/config.go)；准入与冷加载实现见 [准入包](../internal/admission/admission.go)、[租约续期器](../internal/admission/lease.go)、[脚本注册](../internal/admission/scripts.go) 与 [Lua 脚本目录](../internal/admission/lua/)，热路径两段态接入见 [入口流程](../internal/server/v1.go)。

### 8.1 键

```text
lease:c:{cid}        ZSET   member=lease_id  score=到期时间(ms)             消费者并发租约
wal:{cid}            HASH   balance, version, pending,                      钱包快照与单向状态挂起额
                            p:<request_id> → "<state>:<amount>"
lease:up:{uid}       ZSET   member=lease_id  score=到期时间(ms)             上游账户并发租约
rl:{cid}             HASH   tokens, ts                                      TPM 令牌桶
ent:{cid}            STRING 权益 JSON（带 version），TTL 10min ± 抖动
ent:wm:{scope}       STRING 单调版本水位（consumer:{cid} / plan:{pid} / key:{sha256}，保留期 ≥ L2 TTL，防删空后旧读回填）
key:{sha256}         STRING 鉴权摘要（含 entitlement_epoch）或 none（不存在），TTL 60s（配合 key:neg:lru 容量有界）
aff:{global}:lru     ZSET   软前缀缓存亲和全局有界 LRU（member=hash(cid,cap,key), score=到期 ms），上限 4096 条
aff:{global}:val     HASH   软前缀缓存亲和目标（field=member → JSON {u,m,c,s}，兼容旧版 upstream\0model），与 lru 同 slot 原子淘汰，TTL 5min（fail-open）
cool:{upstream}      STRING 上游冷却截止时间戳（ms），429/流内限流、401/403、408/5xx/首字超时降权跨实例共享（fail-open）
```

`{cid}` 是 hash tag：同一消费者的租约、TPM 和钱包落在同一个 slot，准入脚本可以原子操作三者，迁到 Redis Cluster 同样成立。上游租约按另一个 slot 单独获取。钱包 `version` 与权益版本水位独立定义，互不混淆。

所有脚本用 `redis.call('TIME')` 取时间，多个网关实例的时钟偏差不影响租约到期判断。OpenViking 的 `openviking_gateway/lua/kernel_capture_*.lua` 同样以 Redis 服务端时间为准。

### 8.2 准入脚本（一次原子执行）

由 [`admit.lua`](../internal/admission/lua/admit.lua) 原子操作 `lease:c:{cid}`、`rl:{cid}`、`wal:{cid}`：依次清理过期租约并校验并发上限（`consumer_concurrency`）、校验并推算 TPM 令牌桶（`tpm_exceeded` 及需等待毫秒数）、在 `enforce_balance` 开启且预留额为正时检查钱包快照是否存在（`need_load`）与 `balance - pending >= reserve`（`insufficient_balance`）。所有检查全部通过后才写入租约、扣减令牌并写入 `p:<request_id>="reserved:<reserve>"` 与递增 `pending`，任何一步拒绝都不留下部分状态；脚本按 `request_id` 幂等，并对金额与 token 作 IEEE-754 53-bit 安全整数上界校验。

- 预留额由 [EstimateReserve](../internal/pricing/pricing.go) 按准入锁定的价格快照计算。Chat/Responses 入口的输入估算由 [IR.EstimateInputTokensWithRaw](../internal/protocol/ir/ir.go) 取语义估算（图片采用固定视觉预算且同消息多段工具结果共享 `call_id` 只计一次）与剔除图片 URL 字节后的原始正文下界之较大值，既避免 base64 图片膨胀误杀准入，又防止 `response_format.json_schema` 等同协议透传字段绕过预留；embedding/rerank 入口沿用请求体字节数 / 3；输出估算取 `max_tokens`（chat/responses 未指定时取 4096，并在 `enforce_balance` 开启时向转发请求注入对应输出上限使预留与实际转发一致；embedding/rerank 输出估算为 0，按次能力取单次价格），总估算超出 53 位安全整数上限时在建账前直接返回 400 `invalid_request`。
- `need_load` 务实冷加载：Go 侧按 `consumer_id` 走 `singleflight`，在**同一 PG 只读快照（`REPEATABLE READ, READ ONLY`）**中读取钱包 `balance`/`version`、`status='running'` 的预留额，以及 **1.2b 已终态但尚无 `wallet_entries` 扣费流水的应扣额**（`admitting` 行不统一加总），经 [`load_wallet.lua`](../internal/admission/lua/load_wallet.lua) 原子“仅在 `balance` 仍缺失时安装”，不覆盖并发新写入的现存 `p:<rid>`，也不复活已结算项，随后重试准入。
- TPM 和余额是同一个模式：准入时按估算扣，结束时按实际补差（至多一次）。
- 拒绝时返回 429（`consumer_concurrency` 默认 `Retry-After: 1`；`tpm_exceeded` 带向上取整秒且不少于 1 秒的 `Retry-After`）或 402（`insufficient_balance`），错误体用 OpenAI 错误格式。
- 委托子调用（第 5.3 节）两步准入：先经 [`upstream_acquire.lua`](../internal/admission/lua/upstream_acquire.lua) 取服务租约 `lease:c:{svc:kb}`，再对 `sub` 执行不占并发槽的 `admit.lua`（TPM 与余额预留）；第二步明确失败时立即释放前者；第二步超时（结果未知）时释放服务槽并按同一 `rid` 做幂等清理补偿，随后 fail-closed 返回 503。

### 8.3 其余脚本

| 脚本 | 时机 | 动作 |
| --- | --- | --- |
| [`upstream_acquire.lua`](../internal/admission/lua/upstream_acquire.lua) | 每次 candidate attempt 前（及委托服务槽、`/mcp`、`/api/kb`） | 清理过期成员，未满则 `ZADD`，满了返回 `upstream_capacity`，调用方换下一个候选；Redis 故障 fail-closed 返回 503 |
| [`renew.lua`](../internal/admission/lua/renew.lua) | 长流式与慢速非流式（embedding/rerank）每 `renew_interval`（默认 10s） | **专用 Lua 脚本**：先校验 `ZSCORE` 存在且 `> redis_now`，满足才 `ZADD XX` 刷新并返回成功；已过期或已缺失返回失租状态（避免裸 `ZADD XX` 复活已过期成员） |
| [`release.lua`](../internal/admission/lua/release.lua) | 尝试结束 / 请求结束（`context.WithoutCancel`） | `ZREM` 自己的 `lease_id`，不删他人槽位 |
| [`finalize.lua`](../internal/admission/lua/finalize.lua) | 请求结束事务提交后 | **单向预留流转 + 独立 TPM 去重**：仅当 `p:<rid>` 仍存在且处于 `reserved` 时更新为 `finalized:<实际金额>` 并按差值调整 `pending`，若已被结算删除或已 `finalized` 则绝不复活预留；TPM 补差由独立短 TTL 键 `tpmadj:{cid}:<rid>`（120s 窗口）守卫在窗口内至多执行一次，即使零费用结算先于热路径清理 `p:<rid>` 也能完成补差 |
| [`settle.lua`](../internal/admission/lua/settle.lua) | `TopUp` 提交后；零费用终态/准入取消热路径；settler 消费 `usage`/`release`/`wallet_sync` 事件后 | **共用结算脚本**：对批次每个 `rid`，存在则 `HDEL` 并扣减 `pending`，同时在 `settled:{cid}` 记录有界墓碑（24h TTL）阻断迟到 `admit.lua` / 冷加载复活；`new_version > 0` 时单调更新水位 `walver:{cid}`（防冷加载写回旧余额），且在 `wal:{cid}` 已加载 `balance` 时单调刷新 `balance`/`version`，保留其他并发请求的 `p:*` |

**失租处理**：续期返回失租或发生 Redis 故障时，[租约续期器](../internal/admission/lease.go) 以 [`call.ErrLeaseLost`](../internal/call/call.go) 主动 `cancel()` 取消本地上游调用并进入同一套终态竞争（输出前记 `upstream_failed`，已输出按 §4.1 断流与错误帧规则记 `broken_after_output`，不误记为 `client_canceled`），保持并发上限语义一致。极端进程暂停或网络分区下上游实际停止窗口超出网关控制。

和秒杀扣库存的区别：并发槽是借出后必须归还的资源，归还方可能崩溃，所以每个占用带 TTL 由存活方续期、崩溃方由时间回收。litellm 的 `parallel_request_limiter_v3.py` 采用类似的槽登记表。

### 8.4 余额的正确性

可用额度 = PG 余额 − 在途预留 − 已终态但尚未结算的应扣额。单笔请求在 `wal:{cid}` 内严格单向流转：

| 时间点 | `balance` | `p:<rid>` 状态与金额 |
| --- | --- | --- |
| 准入 | 不变 | `reserved:<预留额>` |
| 请求结束补差 | 不变 | 仅当仍为 `reserved` 时转为 `finalized:<实际金额>`；若已被删则 noop |
| settler 提交后 | 单调 `version` 刷新为已扣余额 | `HDEL` 删除并扣减 `pending` |

热路径最佳努力释放与 settler 异步核销共用 `settle.lua`，单次原子执行同时删挂起项并按单调版本刷余额，杜绝“已扣余额但挂起项复活”的少放行与“只删挂起项不刷余额”的多放行。重复投递即使 CTE `RETURNING` 为空，也按输入批次的 `(consumer_id, rid)` 读取最新余额执行 `settle.lua` 修复 Redis；零费用终态与准入中断即使跳过或丢失热路径 `Complete`，也通过同事务落盘的 `release` 事件由 settler 幂等调用 `settle.lua(bal=0, ver=0)` 清理 `p:<rid>` 与 `pending`。

**核账与极端全灭边界**：本设计不做全 Redis `epoch` 关闸在线无损重建，也不运行后台 `SCAN` 扫描修复循环；PG 账实一致性由 [只读 SQL 核账](../internal/admin/reconcile.go) 在单次 `REPEATABLE READ READ ONLY` 快照中核对 3 条不变量（`wallet_mismatches`、`unsettled_terminal_requests`、`outbox_backlog`），经 `GET /admin/reconcile` 暴露。

### 8.5 Redis 不可用

准入阶段访问 Redis 失败时 fail-closed 返回 503，`error.code=admission_unavailable`（降级进程内限流会让多实例上限倍增）。已在途请求在续期失败后按 §8.3 失租策略取消本地上游调用。

## 9. Outbox 与 Kafka [v1.2]

### 9.1 Topic

| Topic | 分区键 | 生产时机 | 消费者 |
| --- | --- | --- | --- |
| `usage.v1` | `consumer_id` | 请求结束事务、清扫事务 | `settler`、`rollup` |
| `entitlement.v1` | `consumer_id` 或 `plan_id` | 管理接口修改套餐、消费者、Key、授权的事务 | 每个网关实例（独立 consumer group `capgate-<instance_id>`） |

`usage.v1` 事件体携带 `event_id`、可选 `event_type`（缺省或 `usage` 为正常用量/计费事件，要求显式非空整数 `cost`；`release` 为零费用预留释放意图；`wallet_sync` 为充值事务同写的持久单调余额刷新意图，保持对旧版无 `event_type` JSON 的兼容）、`request_id`、`consumer_id`、`capability`、`kind`、`input_tokens`、`cached_tokens`、`reasoning_tokens`、`output_tokens`、`usage_status`、`cost`、可选 `rerouted`（缺省 `false`）、可选 `first_output_ms`（指针整数，缺省 `nil` 表示无首字观测，显式 `0` 表示 `0ms` 有效样本）与 `finished_at`，生产端在写入 `capgate.outbox` 前执行契约校验（上游上报负 token 等非法用量在写库前降级为 `usage_status="unknown"`，负值时钟偏差首字耗时不写入事件，避免回滚终态导致清扫按预留额误扣）。`entitlement.v1` 事件体（定义见 [outbox.go](../internal/outbox/outbox.go) 与 [subscriber.go](../internal/entitlement/subscriber.go)）携带 `event_id`、`scope_kind`（`consumer`/`plan`）、`scope_id`、`consumer_id`、`plan_id`、`key_hash`（撤销 Key 时）、`action`（`plan_updated`/`consumer_disabled`/`key_revoked`/`grant_added`/`grant_deleted`）、`epoch` 与 `occurred_at`。

### 9.2 为什么结算走异步

- **热路径只做追加写**：请求结束仅条件更新自己的 `requests` 行并插入 outbox 行，各请求之间无跨请求钱包行锁竞争。
- **热点钱包合并更新**：按 `consumer_id` 分区后，同一消费者的事件在单个 settler 内串行处理，一批事件合并成一次 `UPDATE capgate.wallets`。
- **下游独立扩展**：日汇总、告警、外部 webhook 可挂独立 consumer group 重放，网关代码不变。

### 9.3 Relay

实现见 [Outbox 写入与事件契约](../internal/outbox/outbox.go)、[Relay 轮询与清理](../internal/outbox/relay.go)与 [SQL 定义](../internal/outbox/queries.go)，由 [Worker 入口](../cmd/worker/main.go) 常驻运行。

- 单次周期在同一 PG 事务内用 `FOR UPDATE SKIP LOCKED` 按 `id` 升序领取至多 `worker.relay_batch_size`（默认 200）条未发布记录，经幂等 producer（`acks=all` + `kafka.produce_timeout`）同步等待 broker ack 后更新 `published_at` 并提交；多 worker 并行跑 relay 时互不重叠，发送失败回滚留待重试，发后提交前崩溃由下游幂等吸收重复。
- 已发布行采用定时批量 `DELETE` 清理（保持单表迁移简单，不按天分区），默认保留 `worker.outbox_retention`（7 天）。

### 9.4 Settler

实现见 [批量 CTE 结算与毒丸过滤](../internal/settle/settle.go)与 [SQL 定义](../internal/settle/queries.go)。

1. 每次 poll 按分区串行批处理：对 `cost > 0` 的合法事件在单个 PG 事务内执行批量 CTE（`ON CONFLICT (request_id) DO NOTHING` 去重插流水 → 按 `consumer_id` `GROUP BY` 汇总 → 合并更新 `capgate.wallets`），断言 `updated_wallets == expected_wallets` 且 `applied_total == expected_total`；缺失钱包或外键违例时整笔回滚并按可恢复的数据完整性异常保留未提交前缀原位重试。
2. PG 提交后对**输入批次涉及的每个有效计费 `(consumer_id, rid)`**（包括本批全部重复导致 `RETURNING` 为空的情形），读取最新 `balance`/`version` 并执行 `settle.lua`（第 8.3 节）；对合法的零费用或 `event_type="release"` 事件，即使不做 PG 钱包扣款，也幂等执行 `settle.lua(bal=0, ver=0)` 清理 Redis `p:<rid>` 与 `pending` 并在 `settled:{cid}` 写入有界墓碑（24h TTL）以阻断迟到的 `admit.lua` 或冷加载 `load_wallet.lua` 复活已结算预留；对 `event_type="wallet_sync"` 事件读取当前 PG 钱包快照并单调刷新 Redis 余额与版本水位（`walver:{cid}` 同步防冷加载写回旧余额）。`finalize.lua` 使用独立短 TTL 键 `tpmadj:{cid}:<rid>` 守卫 TPM 补差在 120s 窗口内至多执行一次，即使零费用结算先于热路径清理了 `p:<rid>` 也不会漏做 TPM 补差。`cmd/worker` 与 `cmd/capgate` 同样要求非空 `redis.url` 与 `kafka.brokers` 启动即 fail-fast，且 worker `/readyz` 始终探活 PG 与 Redis。
3. **按每分区连续处理完的前缀提交 Kafka offset**（rebalance 时释放已撤回分区的待重试队列并仅提交仍持有分区的已完成前缀；绝不在某条记录失败时把同分区后续 offset 一并提交导致丢消息）。

**错误分级**：
- **不可恢复的格式/校验毒丸**（仅限 `invalid_json`、`missing_required_field`（含正常用量事件缺失或 `null` 的 `cost`）、`invalid_cost`）：结算解码与 `rollup` 保持一致的核心字段契约，仅忽略 4 个可选 AI 观测字段（`cached_tokens`、`reasoning_tokens`、`rerouted`、`first_output_ms`），避免可选观测字段异常导致跨消费者分歧；对坏格式记结构化 `ERROR` 日志（尽量包含可解析的 `event_id`/`request_id`）并递增固定标签计数器 `capgate_settle_poison_messages_total{reason}` 后跳过推进，避免坏格式阻塞分区；不再维护独立 DLQ 表、DLQ topic 或人工重放接口。
- **可恢复异常（含 `missing_wallet` 与 DB/Redis 瞬态错）**：`missing_wallet` 属于可修复的数据完整性异常，绝不按毒丸跳过；与 PG/Redis 抖动、超时同样保留在未提交前缀中阻塞、记 `ERROR` 报警并由 Kafka 原位退避重试，修复钱包或基础设施恢复后原位落账。

### 9.5 Rollup

实现见 [日汇总消费与查询](../internal/rollup/rollup.go)与 [SQL 定义](../internal/rollup/queries.go)，管理查询接口见 [只读管理接口](../internal/admin/admin.go)（`GET /admin/usage?consumer_id=&day=`）。独立消费组使用 `capgate.processed_events(consumer_group, event_id)` 去重后按 UTC 日期累加 `capgate.usage_daily`（含 `calls`、`input_tokens`、`output_tokens`、`cost` 及 `00010` 追加的 `cached_tokens`、`reasoning_tokens`、`rerouted_calls`、`first_output_ms_sum`、`first_output_samples`；P95/P99 分位保留在 Prometheus `capgate_first_output_seconds` 直方图，不在日汇总表做近似估算）。TTFT 仅在 `first_output_ms != nil` 时累加（显式 `0ms` 计 1 个样本；负耗时统一省略为 `NULL`/`nil`，旧版缺省字段、无首字观测的非流式/工具/清扫调用均对和与样本数加 `0`）；仅已向客户端提交输出的请求保留用量、改道与首字归因（已交付但未收到 usage 帧的中断流发出零费用观测事件以保留改道与首字并释放预留，未向客户端提交的失败/取消请求清零用量与改道归因）；`00010` 升级前存量 `usage_daily` 行的新增 5 列以 `0` 为基线。消费侧直接跳过 `event_type="release"` 与 `event_type="wallet_sync"` 非用量事件（不计入 `calls` 或任何新增观测维度），与 settler 一致跳过缺失/`null` `cost` 等确定性畸形消息防队头阻塞；对新增可选 AI 观测字段（`cached_tokens`、`reasoning_tokens`、`rerouted`、`first_output_ms`）的负值、非法类型或 `int64`/`BIGINT` 累加溢出（批内与 SQL UPSERT 双层检查）仅钳制/剔除该可选字段并记结构化 `WARN` 日志，绝不将合法计费账单整条丢弃或回滚卡死分区，并独立维护按分区连续完成前缀提交。

### 9.6 为什么用 Kafka 与单节点边界

选 Kafka 是为了日志按保留期落盘支持新 consumer group 重放、多 group 独立维护 offset，以及按分区键实现单消费者串行。Go 客户端使用 `github.com/twmb/franz-go`（默认开启幂等 producer）。部署采用单节点 KRaft Kafka，[基础 Compose](../deploy/docker-compose.yml) 将 `KAFKA_LOG_DIRS` 显式指向 `/var/lib/kafka/data` 并绑定命名卷 `kafkadata`（固定 `CLUSTER_ID`），确保常规 `docker compose down` → `up` 重建容器时已发布待消费事件与 offset 不丢失；自动化容器销毁重建验证见 [async_settlement_test.go](../internal/server/async_settlement_test.go)（`TestAsyncSettlementSurvivesKafkaContainerRecreate`）与 [kafkatest.go](../internal/outbox/kafkatest/kafkatest.go)。该单节点拓扑验证进程重启、保留命名卷的容器重建与重放不丢不重，**不宣称 broker 主机级高可用**。

### 9.7 Kafka 不可用与升级注意

网关热路径不直连 Kafka：停机期间请求照常完成并写入 `capgate.outbox`，Redis `pending` 随挂起消耗累计，准入按 `balance − pending` 持续防透支；冷加载时同样把“已终态但尚无扣费流水”的应扣额纳入快照。恢复排空后按两层核对归零：
- **PG 侧（可经 `GET /admin/reconcile` 只读核验 `clean=true`）**：`outbox_backlog == 0`、`unsettled_terminal_requests == 0`、`wallet_mismatches == []`（钱包余额等于充值减扣费、流水无重复）；
- **Redis 侧（独立检查 `wal:{cid}`）**：各消费者 `pending == 0` 且无残留 `p:<rid>`（`GET /admin/reconcile` 只查 PG 快照，不包含 Redis 检查）。
权益变更在停 Kafka 期间按从禁用提交起算的 L1/L2 真实剩余 TTL 生效。

**运维与升级约束**：
- **晋升边界**：若 `PromoteToRunning` 已提交但响应丢失，网关通过 `AbortBeforeDispatchWithRelease` 回收 `admitting`/`running` 行并写释放意图；仅在 PG 持续不可达直至补偿超时的极端故障下，Redis 保留 `p:<rid>` 待 PG 恢复后由 `Sweep` 按状态兜底收敛（`admitting` 释放、`running` 按预留额保守计费）。
- **迁移 `00009` 升级顺序**：从含 `capgate.dlq_messages` 的旧版本升级时，须先停旧 worker、重放或导出表内所有未处理行（确认 `SELECT count(*) FROM capgate.dlq_messages` 为 0）再执行 `mise run db:migrate`（`00009_drop_dlq_messages.sql`）并启动新 worker。
- **配置严格校验**：由于配置加载采用 `yaml.UnmarshalExact`，升级时须移除已删除的 `settlement`、`kafka.usage_dlq_topic` 与 `worker.reconcile_interval` 字段，否则进程会在启动校验阶段拒绝未知字段。

## 10. 对外接口

### 10.1 `/v1`

0.1.0 提供模型发现与 Chat Completions；Responses 随 0.2.0、embeddings 随 0.4.0、rerank 与全入口能力权检随 v1.1 引入。

| 接口 | 行为 |
| --- | --- |
| `GET /v1/models` | 0.1.0 返回配置中的能力名；v1.1 起按套餐过滤 |
| `POST /v1/chat/completions` | Chat Completions 入口，`stream: true/false`；v1.1 起校验套餐能力 |
| `POST /v1/responses` | [0.2.0] Responses 入口，`stream: true/false`；v1.1 起校验套餐能力 |
| [`POST /v1/embeddings`](../internal/server/embeddings.go) | [0.4.0] 非流式，复用候选回退与并发槽。账本记录 `kind=embedding`，v1.1 起校验套餐能力并支持双凭据委托回调 |
| [`POST /v1/rerank`](../internal/server/rerank.go) | [v1.1] 非流式。请求体包含非空 `model`、`query`、非空字符串列表 `documents` 与可选的正整数 `top_n`。网关改写上游 `model`，账本记录 `kind=rerank`。 |

[共用入口流程](../internal/server/v1.go) 定义正文读取、路由和账本错误码。Chat 和 Responses 入口接收 `kind: chat`，embeddings 入口接收 `kind: embedding`，rerank 入口接收 `kind: rerank`。能力种类不匹配返回 400 `capability_kind_mismatch`。身份校验失败返回 401，未授权能力返回 403 `forbidden`，委托验签失败返回 401 `invalid_delegation`。所有网关自建 429（消费者并发超限 `consumer_concurrency`、TPM 限流 `tpm_exceeded`、上游容量满/全冷却 `upstream_capacity` 以及 `/api/kb/*` 并发超限）均返回规范 `Retry-After` 响应头（默认 `1`，TPM 按令牌恢复向上取整秒，全冷却按最小剩余冷却秒数向上取整）。v1.2 准入错误沿用 OpenAI 错误格式：`tpm_exceeded`、`insufficient_balance`、`admission_unavailable`。每个响应带 `X-Request-Id`，请求 ID 也存入 [request context](../internal/requestid/requestid.go)。

流中错误码由 [StreamErrorCode](../internal/protocol/failure.go) 定义：`upstream_stream_broken`、`upstream_timeout`、`upstream_error`、`gateway_shutdown`。

### 10.2 `/mcp`

`POST /mcp` 接收 MCP Streamable HTTP 的 JSON-RPC 请求。v1.1 起与 `/v1` 共用多租户 `IdentityResolver`，内置 KB 工具按 `Plan + kb_grants` 过滤发现与执行（读工具要求读授权，保存要求写授权），签发单跳 EdDSA 委托令牌（`x-delegation`）并由知识库执行显式 ACL 校验；v1.4 起聚合 `mcp_upstreams` 无状态远程工具（按 `Plan.Capabilities` 精确匹配 `<upstream_id>__<tool>` 放行，无需 KB grant），支持 `X-MCP-Exposure: deferred|full` 与 `mcp.on_demand_threshold` 按需折叠为 `find_tools` / `call_tool` 以及 `per_call` 预留结算。单 POST 批处理中每个工具执行分配独立请求 ID 与 `tool_call_id` 并写入账本，同时按 `X-Trace-Id` / W3C `traceparent` 透传 `trace_id`。传输、客户端兼容性和工具契约见 §6.2、§6.4。

### 10.3 知识库管理 [0.4.0；读写授权 v1.1]

文档管理接口（`/api/kb/documents`、`/api/kb/jobs/:id`）见 [HTTP handler](../internal/server/kb.go) 与 [gRPC 客户端](../internal/tools/kb/client.go)，承载多格式文件（Markdown/纯文本/HTML/PDF）上传与目录维护，与 `/mcp` 面向 Agent 的检索工具接口互补。所有接口经消费者并发槽（超限时返回 `429` 并附带 `Retry-After: 1`）与单跳委托令牌传递到知识库，对列表、切块预览、上传、标签更新、删除与任务查询全部执行项目与读写授权校验，覆写上传不提前修改旧生效版本的标签与软删状态；知识库返回的 `PermissionDenied` 映射为 HTTP `403`，`Unauthenticated` 映射为 HTTP `401`，上传被拒时账本记为 `rejected`。

### 10.4 `/admin`

`/admin` 全部使用独立的 `admin_token_env` 管理员凭证。

| 接口 | 版本 | 行为 |
| --- | --- | --- |
| `GET /admin/requests?consumer_id=&trace_id=&since=&client=&limit=&cursor=` | v1.0 | 请求列表，按 `started_at DESC, id DESC` keyset 分页 |
| `GET /admin/requests/{id}` | v1.0 | 请求详情、全部 `attempts` 与直接子请求 `children` |
| `GET /admin/capabilities` | v1.0 | 当前生效的上游与能力静态配置（不含密钥）；补充各候选生效静态权重 `weight` 与能力静态路由摘要 `routing`（`strategy`、`affinity`），不含动态冷却态 |
| `POST /admin/projects` | v1.1 | 创建项目 |
| `POST /admin/plans`、`PUT /admin/plans/{id}` | v1.1 | 创建、替换套餐，项目归属固定，更新时提升套餐版本；v1.2 起同事务写 `entitlement.v1` |
| `POST /admin/consumers`、`POST /admin/consumers/{id}/disable` | v1.1 | 创建消费者（v1.2 起同事务建 0 余额钱包）；禁用并推高权限版本 |
| `POST /admin/consumers/{id}/keys`、`DELETE /admin/keys/{id}` | v1.1 | 签发 Key（明文仅返回一次）、撤销并提升消费者权限版本 |
| `POST /admin/consumers/{id}/grants`、`DELETE /admin/grants/{id}` | v1.1 | 授予、收回文档读写权限，同语句提升消费者权限版本 |
| `POST /admin/consumers/{id}/topup` | v1.2 | 带调用方可重用 `Idempotency-Key` 充值流水并更新钱包（首次 `201 Created`，同键同额重放 `200 OK`，同键异额 `409 Conflict`）；同事务写入 `usage.v1` `wallet_sync` 持久刷新意图，接入 Redis 后同时触发热路径即时刷新 |
| `GET /admin/usage?consumer_id=&day=` | v1.2 | 读取 `usage_daily`（含 `cached_tokens`、`reasoning_tokens`、`rerouted_calls`、`first_output_ms_sum`、`first_output_samples`） |
| `GET /admin/reconcile` | v1.2 | 单次 `REPEATABLE READ READ ONLY` 快照只读核对 3 项 PG 账务不变量：`wallet_mismatches`（钱包余额与流水和不一致）、`unsettled_terminal_requests`（已终态正费用请求缺少匹配消费者、请求 ID 与 `amount = -cost` 的扣费流水）与 `outbox_backlog`（未发布 outbox 行数），返回 `ReconcileReport{..., Clean}`（实现见 [只读核账](../internal/admin/reconcile.go)） |
| `GET /admin/traces/{trace_id}` | v1.3 / v1.4 | 按项目隔离聚合一次 Trace 的调用树、检索漏斗、远程 MCP 工具观测（`mcp_tool` 与 `tool_cost`）、缓存命中与引用可追溯指标 |

创建消费者时必须使用同项目的套餐，并在同一事务中初始化 `0` 余额钱包。`POST /admin/consumers/{id}/topup` 要求单个有效 `Idempotency-Key` 头与正整数微单位 `amount`（校验 `0 < amount <= 2^53 - 1` 且充值后余额不溢出），拒绝服务身份与不存在消费者返回 `404`。签发响应包含 `key`、`id` 和 `prefix`，并使用 `Cache-Control: no-store`。接口与字段见 [管理写入](../internal/admin/access.go)、[只读接口](../internal/admin/admin.go) 与 [钱包包](../internal/wallet/wallet.go)。

## 11. 技术栈

| 用途 | 选型 | 说明 |
| --- | --- | --- |
| HTTP | `github.com/gin-gonic/gin` | SSE 用 `c.Writer` 加 `Flush` 手写 |
| PG | ParadeDB（PG 17，`pg_search`、`vector`、`pg_trgm`），网关用 GORM（底层 pgx） | 镜像版本见 [Compose](../deploy/docker-compose.yml) |
| 迁移 | `github.com/pressly/goose/v3` + 纯 SQL | 两个 schema 各一个目录、各一张版本表，见第 7.2 节 |
| Redis | `github.com/redis/go-redis/v9` | Lua 脚本用 `redis.NewScript`，EVALSHA 失败自动回退 EVAL [v1.2] |
| Kafka | `github.com/twmb/franz-go` | 单节点 KRaft，幂等 producer，按分区连续完成前缀手动提交 offset [v1.2] |
| MCP | [`github.com/modelcontextprotocol/go-sdk` v1.8.0](../go.mod) | 无状态 Streamable HTTP 与 JSON 响应，见 §6.2 |
| gRPC | `google.golang.org/grpc`、Python `grpcio`，`buf` 生成双端绑定 | 网关 → 知识库，见第 6.3 节 |
| 委托令牌 | `github.com/golang-jwt/jwt/v5`（EdDSA）、Python `PyJWT` | 网关签发，知识库验证 [v1.1] |
| 知识库 | Python + uv、`psycopg`、`httpx` | 运行时与依赖版本见 [Python 依赖](../kb/pyproject.toml) 与 [锁文件](../kb/uv.lock) |
| 文档解析 | `markdown-it-py`、`markdownify` + `beautifulsoup4`、`pymupdf4llm` + `PyMuPDF` | 锁定版本见 [Python 依赖](../kb/pyproject.toml) |
| 配置 | `github.com/spf13/viper` | 上游与能力保留在 YAML，不迁入 PG；上游密钥始终仅从环境变量读 |
| 工具版本 | mise（`mise.toml`） | 本地与 CI 固定版本一致 |
| CI | GitHub Actions | 按改动范围跑 Go、Python 知识库、Protobuf 一致性与迁移只追加检查，汇总到 `CI acceptance` |
| 日志 / 指标 | `log/slog`（JSON）、`prometheus/client_golang` | 结构化日志与 `/metrics` [v1.2] |
| 测试 | `testcontainers-go`（PG / Redis / Kafka）+ pytest | 自动化 CI 不调收费上游；整体验收与 Agent 评测用真实上游 |

上游 HTTP 调用用标准库 `net/http`，不引入供应商 SDK。数据访问统一走单个 `*gorm.DB`（模型 API 管 CRUD 与事务，原生 SQL 集中放各包 `queries.go` 管清扫、批量 CTE、rollup 与对账；表结构只由迁移定义，不用 `AutoMigrate`）。

## 12. 目录结构

现有包职责由 [README 包地图](../README.md#包地图) 维护。

后续新增目录按能力版本引入：

| 版本 | 新增目录与职责 |
| --- | --- |
| 后续可选 | `eval/`、`demo/`（按需开展的固定集检索消融、Agent × RAG 端到端对照与压测脚本） |

## 13. 里程碑

v1.0 的里程碑见 [MVP.md](MVP.md) 第 2.6 节；v1.1–v1.3 及后续可选演进划分、正交接缝、改动面与验收标准见 [MVP.md](MVP.md) 第 3–4 节。

## 14. 验收演示与评测

### 14.1 分布式压测与混沌验证 [v1.2 / 后续可选]

v1.0 的验收见 [MVP.md](MVP.md) 第 2.4 节；压测中仅用本地可控 SSE 压测桩 [`cmd/benchstub`](../cmd/benchstub/main.go) 配合 [双实例分布式 Compose](../deploy/docker-compose.distributed.yml) 与 [Nginx 配置](../deploy/nginx.conf) 剥离外网抖动，日常与 Agentic RAG 验收均走真实上游。全部数字注明机器、并发、模型、提交 SHA 与负载参数。

- **网关附加延迟**：同一客户端直连 `cmd/benchstub` 与经网关对比**首个有效文本**延迟（P50/P99），分同协议/跨协议、热连接与并发档位。
- **稳态准入与崩溃回收**：双实例 `gw-a`/`gw-b` 并发压测在 Redis 稳态下在途不超过上限；`kill -9 gw-a` 后 30s 内租约回收；滚动重启不断流。
- **同步 vs 异步结算对照（三条时间线）**：因 `Dispatch` 在 `Finish` 前已向客户端交付首包，**不用 HTTP TTFT 衡量钱包行锁**。在相同开放环到达率下，对单热点钱包与分散钱包分别测量三条时间线（客户端完成、`handler/Finish` 完成、结算落库），对齐连接池与事务持久性，公开批大小分布、积压增长与停流排空时间；仅在取得可归属 PG 锁等待证据（如 `wait_event`）时标注“锁等待 P99”。
- **确定性断点混沌与 Kafka 停机**：覆盖准入后发上游前崩溃、PG 扣费提交后 Redis 修复前崩溃、毒丸跳过与 `missing_wallet` 阻塞原位恢复（自动化确定性故障注入见 [chaos_test.go](../internal/server/chaos_test.go) 与 [settle_test.go](../internal/settle/settle_test.go)）；另基于命名卷持久化覆盖“Outbox 已发布未消费时销毁并重建 Kafka 容器”的结算与日汇总恢复验证（见 [async_settlement_test.go](../internal/server/async_settlement_test.go)），并可基于 [基础 Compose](../deploy/docker-compose.yml) + [双实例分布式覆盖](../deploy/docker-compose.distributed.yml)（含单节点 KRaft `kafka` 与 `worker`）跑 Kafka 停机恢复与双实例滚动重启，验证排空后 3 项 PG 核账不变量与 Redis `pending` 归零。
- **缓存与撤权**：统计重复无效 Key 的负缓存命中率；验证双实例预热后禁用 Key `<1s` 两端同时拒绝，以及“挂起旧读 v7 撞禁用广播 v8 拒写”确定性测试；在固定路由下补 1 组只改变前缀字段的配对实验观察 `cached_tokens` 变化。

### 14.2 检索与 Agentic RAG 定量评测 [后续可选]

在完成并充分理解 v1.3 底座后，按需用固定语料与小规模/扩展题集选择性开展两类定量验证（所有结论注明语料快照、模型版本、提交 SHA 与实际分母）：

- **检索管线消融**：在固定语料与查询集上依次对比旧 `&&&` 基线、修复后的 `|||` OR 混合检索与 `OR + /v1/rerank`，报告 BM25 非零命中率、`Recall@5`、`MRR@10`、最终交付区间覆盖与延迟，用于归因索引分词边界 vs 排序收益。
- **Agent × RAG 端到端联合观测**：以独立 Agent Harness（如 `gopi` 或 pi/Codex）携带 `X-Trace-Id` 经 `/v1` 与 `/mcp` 运行多步问答，通过 `GET /admin/traces/{trace_id}` 汇总任务完成率、**引用可追溯率 / 未交付引用率**、`cached_tokens` 命中率与检索子调用成本占比。

## 15. 参考项目对照

| 项目与位置 | 它的做法 | 本项目的取舍 |
| --- | --- | --- |
| magpie `internal/gateway/ir.go` | 四种协议共用 Part / Event / collector 的中间格式 | 采用同一结构，只保留 Chat 与 Responses 需要的字段 |
| higress `ai-proxy/provider/claude_to_openai.go` | 每对协议一个直接转换器 | 对比项：N 种协议需要 N² 个转换器 |
| higress `ai-quota/main.go` | 请求前检查余额大于 0，结束后 `DecrBy` 实际用量 | 改为准入预留、结束单向状态机补差，稳态透支有上界 |
| new-api `service/billing_session.go` | 预扣 → 结算补差 → 失败退款 | 沿用生命周期，扣余额改为 outbox + Kafka 异步 |
| new-api `model/utils.go` | 进程内累加，定时批量写库 | 对比项：崩溃丢失累加；这里事件先落 outbox |
| litellm `db_transaction_queue/redis_update_buffer.py`、`pod_lock_manager.py` | 增量写 Redis 缓冲，抢锁实例批量写库 | 同一个热点行问题，这里用 Kafka 分区保证单消费者串行 |
| litellm `hooks/parallel_request_limiter_v3.py` | 每个请求一个槽 id + TTL，释放只删自己的槽 | 采用同一做法，增加长流与慢非流式校验未过期续租及失租取消 |
| OpenViking `openviking_gateway/lua/` | 脚本用 `redis.call('TIME')`，写入前校验租约持有者 | 所有租约脚本以 Redis 服务端时间为准 |
| WeKnora `internal/mcpserver/server.go` | 无状态 Streamable HTTP；tool filter 管 `tools/list`，middleware 管 `tools/call` | 同样分开管列表和调用；官方 SDK 下按请求构造只含允许工具的 server，加 receiving middleware 建账 |
| WeKnora `application/service/knowledge_create.go`、`knowledge_housekeeping.go` | 先写库再单独入队 asynq，靠清扫恢复 | 对比项：outbox 解决双写问题 |

## 16. 第二阶段

- **JWT 身份**：校验产品方 JWKS，`sub` 映射消费者，套餐取 claim。
- **告警与 webhook**：新的 consumer group 消费 `usage.v1`，余额越过阈值时通知产品方，同一阈值每天只通知一次。
- **独立 Agent Harness 联动**：外部轻量 Go Agent Harness 经 `/v1`、`/mcp` 与 `X-Trace-Id`/工具结果 ID 上报接入，与网关观测职责解耦。

## 17. 待定事项

- 支持不同维度的 embedding 模型时，确定向量迁移采用新增列还是按模型分表。
