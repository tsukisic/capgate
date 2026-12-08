# MVP 与演进路线

这份文档回答三个问题：MVP 做到哪里为止、分几个里程碑交付；MVP 与 v1.1 为后续版本预留了哪些接缝；之后每个版本加什么、改动哪些代码。

全部版本完成后的目标设计见 [DESIGN.md](DESIGN.md)，每节标注了落地版本。

## 1. 原则

- **每个版本结束时都能真实使用**：pi、Codex 接上就能干活。
- **先立底座，再双轨演进，最后统一评测与压测**：评测的对象必须是一个已经在日常使用的系统，避免在底座未定前重复返工。
- **地基一次搭好，之后每个版本只引入一组新依赖**：第一个里程碑一次搭好 Go、Gin、GORM、PostgreSQL、迁移、Docker、React 面板骨架和 CI；之后每次新引入的依赖，理由都来自上一个版本暴露出的具体问题。
- **后加功能时改动面小**：MVP 与 v1.1 锁定核心接缝（第 3 节），后续版本的改动集中在少数几个包里。

## 2. MVP（v1.0）：单人自部署的模型网关 + 知识库

v1.0 的每个部分都是真实实现，接真实上游、存真实文档，pi 和 Codex 真实在用：

| 部分 | v1.0 的状态 |
| --- | --- |
| 模型网关（协议转换、流式、回退） | 真实实现，接同一第三方平台的 Chat 与 Responses 接口 |
| 知识库（Python 服务） | 真实实现：真实解析与切块，经网关调用真实 embedding 模型，真实的向量 + 关键词混合检索 |
| gRPC（网关 → 知识库） | 真实实现 |
| MCP（`/mcp` + 5 个工具） | 真实实现，pi 真实调用 |
| 控制面板 | 真实实现 |
| 协议与故障测试 | Go 测试内回放真实录制的流并注入故障；整体验收使用真实上游 |

v1.0 简化的是用户和权限这一层：系统里只有一个默认用户，所以不做权限，检索范围就是全部文档；知识库用内部服务令牌回调网关，并通过父请求 ID 继承归属。v1.1 引入多租户、显式文档授权、单跳委托令牌与 `/v1/rerank` 出口；v1.3 在知识库侧补齐 BM25 召回与三段短事务重排，并在网关侧提供纯 API 版 `/v1 × /mcp` 联合观测与引用可追溯闭环。

### 2.1 使用形态

一个人在本机或自己的服务器上执行 `docker compose up`。

- 系统里只有一个默认项目 `default` 和一个默认用户 `me`，所有请求和文档都归到它们名下。
- pi、Codex 等客户端把 base URL 指向网关就能用。
- 可选的请求头 `X-Client: pi@mac` 只用来在请求记录里区分是哪个客户端。
- 部署到服务器上时，在配置里设一个共享访问令牌 `auth.static_token`，所有请求必须携带。它只是一把门锁，不区分用户；没有它，任何能访问端口的人都能花你上游账户的钱。

### 2.2 三层能力

**模型网关**

| 项 | 内容 |
| --- | --- |
| 入口 | `/v1/chat/completions`、`/v1/responses`、`/v1/models`、`/v1/embeddings` |
| 上游 | 同一第三方平台 Command Code 的两个上游条目覆盖 Chat Completions 与 Responses；其他供应商通过上游配置加入。Go 测试内回放真实录制的流并注入故障，整体验收使用真实上游 |
| 协议 | 入口 2 种 × 上游 2 种，四种组合都可用，流式与非流式都可用 |
| 可靠性 | 按候选顺序回退；首个有效内容之前出错就换上游，之后出错写错误帧；客户端断开时取消上游请求；每个上游一个进程内并发上限 |
| 记录 | 每次调用写入 `requests` 和 `attempts`（PG），日志带 `request_id` |

**知识库与 MCP**

| 项 | 内容 |
| --- | --- |
| 写入 | 三种方式：控制面板上传、HTTP 接口上传、Agent 用 `save_knowledge` 写入。支持 Markdown、纯文本、HTML、带文字层的 PDF。每份文档有路径和标签 |
| 入库 | 异步任务，依次完成：解析、按标题层级切块、经网关计算 embedding、jieba 分词建关键词索引、版本原子切换。入库失败时旧版本继续服务 |
| 检索 | 向量与关键词两路召回、RRF 融合、邻块扩展与合并、长度预算；可按路径前缀和标签过滤 |
| 工具 | `search_knowledge`、`grep_knowledge`、`read_document`、`list_knowledge`、`save_knowledge`，经 `/mcp` 暴露（无状态 Streamable HTTP） |

**控制面板 `/ui`**

React + TypeScript 单页应用，构建产物打进网关二进制；页面只调用网关的 JSON 接口（DESIGN.md 第 6.7 节）。

- 请求记录（0.1.0）：列表与详情，展示协议、首包耗时和 token。0.3.0 增加多次尝试展示，0.4.0 增加父子请求跳转。
- 能力（0.1.0）：查看当前配置的上游和能力。能力配置写在 YAML 里，改完重启生效。
- 文档（0.4.0）：展开目录、批量上传、编辑标签、查看生效版本和最新任务、预览切块、软删除。

### 2.3 组件与依赖

```text
pi / Codex ── /v1、/mcp（1.0.0）──▶ gateway
浏览器 ────── /ui、JSON API ───────▶ gateway

gateway（Go） ──┬──▶ Command Code（Chat、Responses）
                ├──▶ BGE-M3（embedding）
                └──▶ kb（Python），经内网 gRPC
kb ── /v1/embeddings 回调 ──▶ gateway

ParadeDB ──┬── gw schema 归网关
           └── kb schema 归知识库
```

Compose 的常驻服务为 `postgres`、`gateway` 和 `kb`。`postgres` 健康后，一次性的 `migrate` 依次执行 `gw` 与 `kb` 的迁移，成功退出后启动网关与知识库。控制面板打包在网关镜像里，Node 只在构建镜像时使用。协议与故障测试在 Go 测试内回放真实录制的流，整体验收使用真实上游。MVP 不需要 Redis，也不需要 Kafka。参见 [Compose 配置](../deploy/docker-compose.yml)。

### 2.4 验收

1. pi 用 `openai-completions` 模式、Codex 用 Responses 协议，经网关分别调用两个真实上游，完成带工具调用的多轮任务；四种协议组合的表驱动测试全部通过。
2. Go 测试内回放真实录制的流并注入故障：首包前出故障时自动换上游；首包后断流时客户端收到错误帧。整体验收使用真实上游，在 pi 里按 Esc 后上游连接关闭。
3. 在面板上传自己的笔记，入库完成后，pi 经 `/mcp` 回答笔记里的问题并给出 `kb://` 引用。用同一路径上传一份损坏的文件，任务失败，检索仍然返回旧版本。
4. pi 用 `save_knowledge` 记下一条结论，之后开新会话能搜到它。
5. 面板里能看到上面每一次调用的记录，包括知识库入库和检索时发起的 embedding 子调用。

### 2.5 MVP 不包含的功能

| 功能 | 加入版本 |
| --- | --- |
| 精简多租户、API Key、显式文档授权、单跳 EdDSA 委托、防死锁消费者槽、微单位计费与 `/v1/rerank` 出口 | v1.1 |
| Redis 分布式准入与续租、两级水位缓存、多实例排空、Outbox + Kafka 异步批量结算、对账与精确死信重放、指标 | v1.2 |
| BM25 召回修复、三段短事务 `/v1/rerank` 接入、`get_job_status` 与纯 API 版 `/v1 × /mcp` 联合观测及引用可追溯闭环 | v1.3 |
| 更大规模 Agent × RAG 真实任务联合评测、按需扩展的检索策略/旋钮与压测战报 | 后续可选阶段 |

### 2.6 v1.0 的里程碑

v1.0 分五个里程碑交付。第一个里程碑一次搭好地基，之后每个里程碑加一种能力，接口和对应的面板页面一起交付。每个里程碑结束时，pi 或 Codex 都能真实使用当时的系统。

| 里程碑 | 交付 | 面板 | 新增依赖 |
| --- | --- | --- | --- |
| 0.1.0 地基与透传 | `docker compose up` 起 PG、执行迁移、起网关；pi 用 Chat 协议经网关调用第三方平台，流式输出和按 Esc 取消都正常；每次调用写入 `requests`、`attempts`；门锁令牌、默认身份与归属列就位；SIGTERM 时在途对话输出完再退出；CI 跑 Go 与前端检查 | 请求记录、能力 | Go、Gin、viper、GORM、PostgreSQL（pgvector）、goose、testcontainers、Docker Compose、React + TypeScript + Vite、GitHub Actions |
| 0.2.0 协议互转 | 协议 IR；Responses 入口 ↔ Chat 上游、Chat 入口 ↔ Responses 上游（Command Code），四种组合流式与非流式都可用；Codex 接入；Go 测试内回放真实录制的流；整体验收使用真实上游 | 请求详情显示入口协议与上游协议 | 无（golden 测试） |
| 0.3.0 回退与可靠性 | 候选按配置顺序最多尝试三次；首个有效内容前遇可重试故障时回退；流式有效内容提交后失败时按客户端协议写错误帧；每个上游 ID 的进程内并发上限，满载候选跳过，全部满载返回 429；Go 测试内的录制流与故障场景；整体验收使用真实上游 | 请求详情显示多次尝试 | 无 |
| 0.4.0 知识库入库 | Compose 部署知识库，网关经 gRPC 提交任务；支持 Markdown、纯文本、HTML 与带文字层的 PDF；异步解析、切块、经 `/v1/embeddings` 生成向量、写入 BM25 索引、原子切换生效版本与延后清理 | 文档页（目录、上传、任务、切块预览、标签、删除），请求详情显示入库的 embedding 子调用 | Python + uv、gRPC + buf、psycopg、httpx、ParadeDB（PG 17，pg_search、pgvector、pg_trgm）、markdown-it-py、pymupdf4llm / PyMuPDF、Beautiful Soup、markdownify |
| 1.0.0 检索与 MCP | 混合检索与装载；`/mcp` 与五个工具；第 2.4 节全部验收通过 | 无新页面 | MCP go-sdk |

Milestone 以版本号命名，该里程碑最后一个 PR 提升 `VERSION`，合并后打 `v<版本>` tag。v1.1 起每个版本一个里程碑：1.1.0 到 1.4.0，后续大规模评测按需开展。

## 3. 预留的接缝：后加功能时侵入性有多大

认证方式、计费、限流、检索策略都可以后加：它们要么是管线上新插入的一个阶段，要么是新增的几张表。真正有侵入性的是已经落盘的数据形状，以及被大量调用点依赖的数据结构。

v1.0 预留的基础接缝：

| 接缝 | v1.0 里的样子 | 后续版本 |
| --- | --- | --- |
| Principal 解析中间件 | `DefaultResolver`：校验可选的 static token，返回 `{project: default, consumer: me}` | v1.1 增加 `APIKeyResolver` 并保留 `auth.mode=single_user` 兼容，下游代码不变 |
| 归属列 | `requests`、`kb.documents` 从第一版起就有 `project_id` 和 `consumer_id`（或 `created_by`），文档路径按 `(project_id, path)` 唯一 | 不需要重做归属结构 |
| 查询过滤与授权 | 查询使用默认项目，按 `scope`、`tags` 过滤 | v1.1 通过 gRPC metadata 传入单跳委托令牌，构造显式可见文档谓词覆盖全部 KB RPC |
| 子调用归属 | 知识库回调携带内部服务令牌与 `X-Parent-Request-Id`，按父请求归属记账 | v1.1 在多租户模式关闭无令牌回退，改用服务 API Key 与 `X-On-Behalf-Of` EdDSA 委托令牌 |
| 调用结果 | 代理层返回结构化的 `Outcome`（状态、用量、首包时间） | v1.1 计费、v1.2 结算、v1.3 观测均读 `Outcome`，代理层主循环稳定 |
| 上游候选与并发槽 | 静态路由返回有序候选；进程内信号量管上游槽 | v1.1 抽象 `ConsumerSlots`；v1.2 整体换为 Redis 共享租约 |
| 面板与接口 | 面板是 JSON 接口的一个调用方 | v1.1 管理能力与 v1.3 Trace 联合观测均只提供 JSON API，不再扩建前端表单或可视化页 |
| 表结构演进 | 合并后的迁移文件只追加，CI 检查；基础数据由迁移插入 | 新表、新列一律追加迁移；v1.2 与 v1.3 共享 `public.goose_version_capgate`，合入与发版按版本号顺序排列 |

v1.1 额外锁定 **3 道正交接缝**，使 **v1.2（Track A 分布式管控与账务）** 与 **v1.3（Track B RAG 核心闭环与联合观测）** 彻底解耦：

1. **接缝 1 · 单跳委托与显式可见文档谓词**：`kb_service` 内部只依赖 `AuthContext` 的显式可见性谓词（区分无限制、显式允许集、拒绝全部，多条 grant 保留 `(prefix, tags)` 配对取并集后再与用户过滤相与），无论运行在单人模式还是多租户模式，检索引擎内部逻辑不变。
2. **接缝 2 · `/v1/rerank` 出口 + 旁路观测摘要表**：`/v1/rerank` 与 `/v1/embeddings` 同构复用回退、槽位与账本；v1.3 的检索漏斗、缓存命中与引用可追溯摘要在请求结束时最佳努力单次写入独立旁路表 `capgate.request_observations(request_id PK)`，不污染高频更新的 `capgate.requests` 热表。
3. **接缝 3 · 跨服务 Trace 与逐调用工具关联**：透传 `X-Trace-Id`（缺省兼容解析 W3C `traceparent`），并为每次 MCP `tools/call`（含单 POST 批处理）分配并记录独立 `tool_call_id`，外部 Agent Harness 可在不侵入网关核心的前提下把模型轮次与工具证据焊成因果树。

## 4. 演进路线

| 版本 | 一句话 | 新增依赖 |
| --- | --- | --- |
| **v1.0 MVP** | 单人可用：跨协议中转 + 知识库 + MCP + 控制面板（分五个里程碑，见第 2.6 节） | Go、ParadeDB、React + TypeScript、Python |
| **v1.1 共享底座** | 精简多租户、单跳 EdDSA 委托与全入口 ACL、防死锁槽、微单位计费与 `/v1/rerank` | 无（Go/Python JWT EdDSA 库） |
| **v1.2 分布式管控与异步结算**（Track A） | `1.2a` Redis 原子准入与同步基线 → `1.2b` Outbox + Kafka 异步批量结算、水位广播与混沌对账 | Redis、Prometheus、Kafka（单节点 KRaft） |
| **v1.3 RAG 核心闭环与轻量联合观测**（Track B） | 修复 BM25 召回、三段短事务接入 `/v1/rerank`、`get_job_status`、旁路观测表与 `GET /admin/traces/{trace_id}` 引用可追溯 API | 无 |
| **v1.4 生产加固、日汇总观测与无状态远程 MCP 聚合** | 结算面收敛与零费用预留释放、代理/路由加固、日汇总 AI 观测维度、MCP 指引与轻量 Prompt、无状态远程 MCP 聚合与按需懒加载 | 无 |
| **后续可选演进**（吃透核心架构后按需选择） | 大规模固定集 RAG 消融、`A0–A3` Agent × RAG 真实任务联合评测、小样本验证长出的检索旋钮 | 按需（`eval/`、`demo/`） |

### v1.1 共享底座：多租户、单跳委托、防死锁槽与统一计费出口

- **目标**：在不破坏 `auth.mode=single_user` 单人自部署兼容的前提下，立住多租户隔离、单跳 EdDSA 委托鉴权、防死锁并发槽、微单位计费与 `/v1/rerank` 出口，并锁定 Track A / Track B 的全部契约接缝。
- **新增**：
  - 表与列（`migrations/00004`、`kb/migrations/00005`）：`capgate.plans`、`capgate.api_keys`、`capgate.kb_grants`、`consumers.plan_id` 外键；`capgate.requests` 补可空列 `cached_tokens`、`reasoning_tokens`、`tool_call_id`；`kb.document_versions` 补可空列 `pending_tags`。
  - 身份与极简 `/admin` JSON API：`APIKeyResolver` 按 `sha256(key)` 查库拒撤销 Key；`/admin/*` 拆出独立 `admin_token_env`（保留 `single_user` 旧配置下面板单 token 兼容）；提供 `projects`、`plans`、`consumers`、`disable`、`keys`、`grants` 的 JSON CRUD API（不建后台前端表单，能力与上游配置继续留在 YAML）。
  - 全入口统一鉴权：`GET /v1/models`、所有 `/v1` 模型执行入口（chat/responses/embeddings/rerank）与 MCP `tools/list` / `tools/call` 共用同一份 `Plan + kb_grants` 判定。
  - 单跳 EdDSA 委托与全 RPC 权检：仅 `Gateway → kb_service → Gateway` 一跳；多租户模式关闭无令牌 `X-Parent-Request-Id` 回退，强制服务凭据 + EdDSA 双验；`kb_service` 对全部业务 RPC（`Search`/`Grep`/`Read`/`List`/`GetJob`/`CreateDocument`/`UpdateTags`/`DeleteDocument`，同步覆盖 `/mcp` 与 `/api/kb/*`）执行显式可见文档谓词与写路径隔离；覆写上传不提前修改旧生效版本的 `tags` 与 `deleted_at`。
  - 防死锁 `ConsumerSlots`：v1.1 以进程内信号量实现（v1.2 无缝换 Redis ZSET），普通请求占 `consumer_id` 槽，委托回调占 `svc:kb` 槽。
  - 微单位计费契约与 `/v1/rerank`：YAML 能力增加可选 `price`（int64 微单位），`ir.Usage` 与解码器提取 `cached_tokens`、`reasoning_tokens` 并在结束时落库 `cost`；新增 `POST /v1/rerank`（复用候选回退、上游槽与账本，严格校验返回 index 与 score），示例配置指向宿主机 `BAAI/bge-reranker-v2-m3`。
- **改动面**：新增 `internal/entitlement`、`internal/delegation`、`internal/consumerslots`、`internal/pricing`；扩展 `internal/identity`、`internal/admin`、`internal/proxy`、`internal/tools/kb` 与 `kb/kb_service/auth.py`；全部 KB RPC 权检验收通过后开放多租户 KB 流量。
- **验收**：
  - 两项目同路径的读、改标签、删除与查任务严格隔离，越权拒绝且数据库最终态不变；授权标签与请求标签空交集时拒绝放行（不退化为全库可见）；
  - 直接调用套餐外 `/v1` 模型返回 403；伪造/篡改 `X-On-Behalf-Of` 返回 401；越权 capability 返回 403；禁用用户立即阻断其 24h 入库任务的后续收费回调；
  - 消费者 `max_concurrency=1` 调 `search_knowledge` 触发 embedding/rerank 回调时不死锁，子调用计费归属 `sub`；
  - `auth.mode=single_user` 旧配置跑通面板、MCP、上传与 embedding 回调零回归。

### v1.2 分布式管控与异步结算（Track A）

分连续两段 `1.2a → 1.2b` 推进，共用同一套钱包表、双实例 Compose 拓扑与仅标准库的本地可控 SSE 压测桩 `cmd/benchstub`（仅用于剥离外网抖动）。

- **1.2a · Redis 原子准入、两段终态乐观锁与同步扣费基线**：
  - 迁移（`00005`）：`capgate.wallets`、`capgate.wallet_entries(request_id UNIQUE)`、`POST /admin/consumers/{id}/topup`（带调用方可重用 `Idempotency-Key`）。
  - 两段态与终态乐观锁：`requests` 引入 `admitting → running` 边界（拒绝/崩溃由 `admitting` 抢终态收 0，仅 `admitting → running` 赢家可发上游）；`Finish` 与 `Sweep` 事务首句均按预期前态执行 `UPDATE ... RETURNING`，仅赢家写 `attempts`/扣费/出站；清扫阈值留出 `max_timeout + 落账宽限`。
  - Redis + Lua 准入与续租：`{cid}` hash tag 原子 `admit.lua`（`redis.call('TIME')`、微单位安全整数上限校验、消费者并发 + TPM + 余额预留）；委托子调用两步准入（`svc:kb` 槽 + `sub` TPM/余额）；专用 Lua 续租脚本校验 `ZSCORE > redis_now` 才续期，慢速非流式请求同样续租，失租由网关 `cancel()` 取消本地上游调用并进入终态竞争。
  - 务实冷加载与两级缓存：部署禁止钱包键淘汰（`noeviction`），Redis 不可用 fail-closed 返回 503；冷加载按 `consumer_id` 经 `singleflight` 在同一 PG 快照读余额、`running` 预留额及 `1.2b` 已终态未扣款应扣额，原子“仍缺失才安装”（不覆盖现存挂起项）。两级权益缓存 L1（继承 L2 剩余 TTL）→ L2（±10% 抖动）→ PG（设查询超时），配短 TTL 容量有界负缓存与每实例每键 `singleflight`。
  - 双实例运维与同步基线：Compose 增加 `redis`、拆 `gw-a`/`gw-b` + `nginx`；`/readyz` 增加 Redis 探针；暴露 `/metrics`；记录同步扣费下热点钱包与分散钱包的三条时间线基线及可重跑参数。
- **1.2b · Outbox + Kafka 异步批量结算、单调水位广播与三断点混沌对账**：
  - 迁移（`00006`）：`capgate.outbox`、`capgate.usage_daily`、`capgate.processed_events`、`capgate.dlq_messages` 及权益单调序号 `capgate.entitlement_epoch_seq`。
  - 热路径切换：`Finish` 与 `Sweep` 将同步扣钱包替换为同事务 `INSERT capgate.outbox(topic='usage.v1', key=consumer_id)`。
  - 单向预留状态机：`p:<rid>` 仅单向流转 `reserved → finalized → deleted`，补差 Lua 仅更新仍存在且为 `reserved` 的项（已删 noop），settler 与 reconcile 共用 `settle.lua`（原子删本项 + 单调版本刷余额，重复消费亦按输入批次修复 Redis）。
  - `cmd/worker` + 单节点 KRaft Kafka（`franz-go`）：relay 用 `FOR UPDATE SKIP LOCKED` + 幂等 producer（`acks=all` + ack 超时）；settler 按 `consumer_id` 分区消费，批量 CTE 去重插入流水后按钱包汇总（校验更新钱包数等于涉及不同钱包数、扣款总额等于新流水和，缺钱包回滚），按每分区连续完成前缀提交 offset；确定性坏数据直进 DLQ（确认持久化后再推进源分区 offset），支持按原消息身份精确重放与审计；`rollup` 去重累加日汇总，`reconcile` 用 `pg_try_advisory_lock` 防重扫并暴露 `/admin/reconcile`。
  - 双实例单调水位广播：权限变更同事务写 `entitlement.v1`，各网关实例以独立 consumer group `gw-<instance_id>` 消费并推高保留期 `≥ L2 TTL` 的单调水位（L1/L2 拒写低版本回填），委托回调直查权威态。
- **验收**：
  - `1.2a` 门禁：`admitting/running` 与 `Finish/Sweep` 终态竞争确定性单测通过；Redis 稳态双实例并发不超上限、`kill -9` 后 30s 内回收；同步基线可重跑落档；
  - `1.2b` 门禁：热点钱包批量 CTE 单测（同钱包 2 新 + 1 重复）通过；挂起旧读 v7 撞禁用广播 v8 拒写通过；双实例预热后禁用 `<1s` 两端同时拒绝；3 个确定性断点（准入后发上游前、PG 扣费后 Redis 修复前、DLQ 确认后源 offset 提交前）与 Kafka 停机 5 分钟恢复后 4 项核对归零（积压清零、流水无重、余额与流水一致、Redis 无残留挂起项），滚动重启不断流。

### v1.3 RAG 核心闭环与轻量联合观测（Track B）

聚焦最小高价值闭环：把已有 `/v1/rerank`、检索召回硬伤与 `/v1 × /mcp` 联合观测焊成完整可用底座，克制不扩张（不引入多域静态路由、前端 `TraceDetail` 页或面向 Agent 的底层检索旋钮）。

- **新增**：
  - **PR 1 · RAG 核心召回与三段短事务重排**（纯知识库 + Proto + MCP 诊断透出，零数据库迁移）：
    - **BM25 召回修复**：在固定 ParadeDB `v0.26.0-pg17` 上将 `kb/kb_service/retrieval.py` 中的全词合取 `&&&` 改为 `|||`（OR 匹配），并加入精简中英文停用词表过滤纯噪音虚词，先不动索引迁移；
    - **三段短事务接入 `/v1/rerank`**：拆分为短事务 1（`REPEATABLE READ, READ ONLY` 完成 ACL 过滤 + BM25(50) + Vector(50) → RRF 融合取 top-30 及正文后释放快照）→ 事务外（带统一总 `deadline` 与 `X-Parent-Request-Id` / `X-On-Behalf-Of` 调用网关 `/v1/rerank`，未配置/超时/4xx/5xx 自动降级回 RRF 并记录 `degrade_reason`）→ 短事务 2（按 `version_id` 复核仍为 `active_version_id` 且满足显式 ACL 后执行既有邻块扩展与预算装载）；
    - **紧凑诊断**：`SearchResponse` 新增 `SearchDiagnostics`（`bm25_hits`、`vec_hits`、`fused_hits`、`reranked`、`degrade_reason`），`search_knowledge` 经 `structuredContent` 透出，保持文本通道紧凑。
  - **PR 2 · `get_job_status` 与纯 API 版 `/v1 × /mcp` 联合观测闭环**：
    - **迁移（`00007`）**：新增 4 列旁路观测表 `capgate.request_observations(request_id PK, kind, payload jsonb, created_at)`（请求结束 best-effort 单次写入，失败只记日志不阻塞主链路），并为默认套餐补齐 `get_job_status` 能力；
    - **MCP 工具闭环**：新增 `get_job_status(job_id)`（复用带 ACL 的 `GetJob` RPC，闭环 `save_knowledge`）；
    - **联合观测与引用可追溯**：MCP 工具侧记录交付区间（`uri`、`version_seq`、`chunk_start`、`chunk_end`、`truncated`）与检索漏斗；LLM 侧复用代理层既有 `observeEvent` 仅从最终交付候选的 `ir.EventTextDelta` 提取 `kb://` 引用句柄（兼容含空格路径，排除 reasoning 与工具参数）；新增 `GET /admin/traces/{trace_id}` 按项目隔离聚合调用树（含 embedding/rerank 子调用成本）、`cached_tokens` 命中率、**引用可追溯率**（精确到块 / 仅文档 / 未交付）与重复检索次数。
- **验收**：
  - 自然语言含停用词与中英混合查询（如 Gin 文档用例）BM25 不再归零；
  - 三段短事务重排成功、重排超时/错误优雅降级、重排期间文档切版/撤权在短事务 2 被正确过滤；
  - `get_job_status` 具备完整租户 ACL；含空格路径 `kb://` 引用与单 POST 多工具关联准确，`GET /admin/traces/{trace_id}` 准确汇总调用树与引用可追溯指标；从 `v1.2.0` 存量库顺序升级至 `v1.3.0` 通过。

### v1.4 生产加固、日汇总观测与无状态远程 MCP 聚合

在保留上述 v1.0–v1.3 历史里程碑演进记录的基础上，v1.4 围绕**纯后端多租户 AI 能力网关**完成了架构收敛、代理加固、观测补齐与远程工具聚合（`VERSION` 提升至 `1.4.0`）：

- **移除非核心支线**：移除前端控制面板（`web/`、`internal/ui/` 及对应构建/CI 作业）、知识库旧版 `overlap_chars` 历史回填逻辑（检索侧统一 `COALESCE(overlap_chars, 0)`），并将 Prometheus 指标前缀统一为 `capgate_*`；
- **收敛单一鉴权路径**：移除 `single_user` / `DefaultResolver` / `static_token` 双轨分支与未鉴权 `X-Parent-Request-Id` 回退，网关与知识库统一运行在多租户 `api_key` + 单跳 EdDSA 委托架构下（本地开发由 `scripts/dev-env.sh` 生成密钥与密钥对）；保留 `/api/kb/*` 作为多格式文档上传管理 API；
- **代理与路由层加固**：
  - 上游连接池显式配置 `MaxIdleConns=512`、`MaxIdleConnsPerHost=128`、`IdleConnTimeout=90s`；
  - 候选路由支持 `ordered` / `weighted`（Nginx SWRR + 亲和回补权重）、分层冷却（`429`/HTTP 200 流内 `rate_limit_error` 立即冷却，`401`/`403` 立即按 `max_duration` 冷却并对外收敛为 `502`，`408`/连续 5xx 退避，首字超时独立连续计数）与全路径 `429 Retry-After`（含同协议 Chat/Responses/Embedding/Rerank、跨协议、流内限流耗尽与 `/api/kb/*` 并发超限）；
  - 缓存价值感知 `auto` 亲和（工具回环必锁、普通跨轮需 `PromptTokens >= 1024 || CachedTokens >= 1024` 且短问答清旧绑定、`ordered` 替补在主节点恢复后回切、向后兼容结构化 Redis 编码）与 `within_turn` / `session` / `off` 模式；
  - 新增 `proxy.first_output_timeout`（默认 `45s`，覆盖所有读 SSE 的模型尝试，忽略 `: keep-alive` 假活，严格分离父/子 context 取消归因，总截止与首字超时映射 `504`）及 Chat/Responses HTTP 200 SSE 流内 `rate_limit_error` 提交前切备与提交后不重复发错误帧。
- **结算面收敛与零费用预留闭环**：
  - 零费用终态（失败/取消/免费）、`admitting` 超时及准入后 `PromoteToRunning` 失败均在同一 PG 事务内向 Outbox 写入可重试的 `release` 释放意图事件，由 `settle` 幂等执行 `settle.lua` 清理 Redis `p:<rid>` 与 `pending`，`rollup` 跳过纯释放事件不计入用量；
  - 去除 `capgate.dlq_messages`（追加 `migrations/00009_drop_dlq_messages.sql`）、`usage.v1.dlq` 与人工重放接口；生产端写 Outbox 前校验事件，`settle` 仅对不可恢复的格式/校验毒丸记结构化 `ERROR` 日志并递增 `capgate_settle_poison_messages_total{reason}` 后跳过，`missing_wallet` 与瞬态错保留未提交前缀原位重试；
  - 移除 `internal/reconcile/` 后台扫描修复与 `?repair=true`，拍扁为 `internal/admin/reconcile.go` 单次只读快照事务核对 `wallet_mismatches`、`unsettled_terminal_requests` 与 `outbox_backlog`；
  - 移除 `settlement.mode: sync`，生产入口 `cmd/capgate` 缺 Redis/Kafka 配置即 fail-fast，`cmd/worker` 独占请求清扫，并统一基础 `deploy/docker-compose.yml` 与 `-f` 双实例覆盖文件 `deploy/docker-compose.distributed.yml`。
- **日汇总 AI 观测维度与能力静态路由摘要**：
  - 追加 `migrations/00010_usage_daily_ai_metrics.sql` 为 `capgate.usage_daily` 增加 5 个 `BIGINT NOT NULL DEFAULT 0` 列（`cached_tokens`、`reasoning_tokens`、`rerouted_calls`、`first_output_ms_sum`、`first_output_samples`，升级前存量行以 `0` 为基线；P95/P99 分位保留在 Prometheus）；
  - 打通 `call.Outcome.Rerouted`（按实际候选计划首位偏离判定，覆盖槽满跳过与提交前切备，排除未交付请求与同节点重试，与亲和 `StoodIn` 解耦）与 `first_output_ms`（仅 `!= nil` 计样本，显式 `0ms` 计 1 样本，负耗时统一省略）经 `ledger.SettlementEvent` → `outbox.UsageEvent` → `rollup` 到 `GET /admin/usage`（已交付但无 usage 的中断流发出零费用观测事件以保留改道与首字并释放预留）；`rollup` 对 `usage_daily` 累加溢出与新增可选观测字段异常做批内与 SQL 双层保护并告警，兼容旧版 JSON、跳过纯释放事件，`settle` 忽略 4 个可选 AI 观测字段并与 `rollup` 保持核心字段一致解码以防跨消费者分歧；
  - `GET /admin/capabilities` 在兼容既有字段的前提下补充候选静态生效权重 `candidate.weight` 与能力静态路由摘要 `capability.routing`（`strategy`、`affinity`），不暴露多实例动态冷却态。
- **MCP 服务端指引、检索异常漏斗提示与轻量 Prompt**：
  - 升级 `ServerOptions.Instructions` 与 `get_job_status` 描述：保留 `outline=true` 与 `kb://<path>#chunk-N` 引用契约，补齐同 Bearer API Key 经 `POST /api/kb/documents`（`multipart/form-data`）上传 ≤ 10 MiB PDF/HTML/MD/TXT 并轮询 `get_job_status`（或 `GET /api/kb/jobs/:id`）的指引，`get_job_status` 覆盖 `save_knowledge` 与 HTTP 上传两类任务；
  - `search_knowledge` 在健康态保持文本原样零噪音，在异常态（`results==0 || bm25==0 || vec==0 || !reranked`）于文本末尾追加单行 `[search_diagnostics: bm25=%d vec=%d fused=%d reranked=%t degrade=%s]`（空 `degrade` 规范化为 `none`），同时保持 `structuredContent` 字节级不变；
  - 新增唯一轻量通用 Prompt `kb_usage_guide`：按请求复用同一权限谓词（需 KB `read` 授权且套餐含至少一个授权 KB 读工具）动态注册并在接收中间件校验 `prompts/get` 防止越权直调，仅当具备 KB `write` 授权时附带单句写入/HTTP 上传提示，`prompts/list` 与 `prompts/get` 零账本写入、零消费者并发槽占用。
- **无状态远程 Streamable HTTP MCP 聚合、按需懒加载与按次计费**：
  - 新增顶层 `mcp_upstreams`（`id` 仅 `[a-z0-9_-]`、不含 `__` 且不以 `_` 结尾）与 `mcp.on_demand_threshold`（默认 `10`，`0` 关闭自动折叠）配置与严格校验，仅允许 `per_call` 微单位计费；
  - 新增 `internal/mcproxy`：复用 `http.Client`（拒绝全部 HTTP 重定向以防跨源凭证外泄与同源 `307`/`308` 静默重放）与每上游可重建 `mcp.ClientSession`（`DisableStandaloneSSE: true`、`MaxRetries: -1`，单次超时不拆共享会话、会话级故障异步摘除并在下次调用前重建，禁止自动重放 `tools/call`），自定义 `RoundTripper` 仅注入配置凭证与 `X-Trace-Id`、全握手与调用拒绝 `Mcp-Session-Id` 有状态对端、在交付 SDK 前按 `max_response_bytes + 1` 完成有界缓冲并显式拦截超限响应（覆盖分块 JSON 与 SSE），并通过按授权上游过滤的短生命周期发现会话全分页 `ListTools` + `singleflight` + `catalog_ttl` 缓存与失败短退避实现单上游局部降级；
  - 统一多租户精确 `<upstream_id>__<tool>` 权限校验与按需懒加载（请求携带 `X-MCP-Exposure: deferred` 或未设头且授权远程工具数 `> on_demand_threshold` 时以 `find_tools` + `call_tool` 替代 N 个远程工具 schema，`X-MCP-Exposure: full` 强制全量直出；`find_tools` 零账本/零并发槽且严格租户隔离，`call_tool` 与直调共用准入、按次计费、Trace 与指标管线）；
  - 付费远程工具接入 `StartAdmitting → admission.Admit → PromoteToRunning → 1 条真实 MCP attempt → Outbox/Settler/Rollup` 闭环，跨全协议版本桥接 HTTP 断连取消；仅确认成功（`!IsError && !NeedsInput()`）且 PG 终态 + Outbox 事务提交成功时按 `per_call` 计费并返回结果，落账失败或输掉终态竞争时返回明确未确认错误，失败/`IsError`/超时/取消及超龄 `running` `kind='tool'` `Sweep` 一律走零费用释放；
  - 扩展 `internal/observe`（`kind="mcp_tool"` 与 `TraceCost.tool_cost`）和 `internal/metrics`（有限基数 `capgate_mcp_tool_calls_total{upstream,status}`、`capgate_mcp_tool_duration_seconds{upstream}`），零新增数据库迁移。

### 后续可选演进（吃透核心架构后按需选择）

以下内容不再串行绑定在主线开发中，按小样本实测暴露出的真实需求选择性定量推进：

- **小量级对比验证与按需参数**：用小规模固定题集对比 `BM25(OR)`、`Vector`、`Hybrid`、`Hybrid + Rerank` 端到端检索效果；若实测暴露出具体场景需要检索参数或 `outline_document` 等原语，再自然生长。
- **大规模联合评测与压测收口**：固定集双基线盲测消融、真实上游 `A0–A3` 工具组对照、完整三时间线同步 vs 异步压测战报（`eval/`、`demo/`）。
- **明确延后/不做**：按路径前缀写死的静态多域路由策略、控制面板前端 `TraceDetail` 可视化页、输入桶构成估算与外部 Harness 自定义上报协议。
