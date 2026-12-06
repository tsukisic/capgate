# CapGate

用 Go 写的 AI 能力网关。Agent 循环留在客户端，循环要调用的、有成本的能力挂在网关后面：模型经 OpenAI Chat Completions 与 Responses 两种协议入口调用，可以互相转换；知识库等工具经 MCP 暴露。每次调用都留下记录，可以在控制面板查看。

默认 `auth.mode=single_user` 面向单人自部署：pi、Codex 等客户端把 base URL 指向网关即可使用；v1.1 起支持 `auth.mode=api_key` 多租户模式、单跳 EdDSA 委托与全 RPC 显式文档 ACL、微单位计费与 `POST /v1/rerank`；v1.2 起支持 Redis 原子准入与两级水位缓存、Outbox + Kafka 异步批量结算、定时对账与双实例分布式部署；v1.3 起修复知识库 BM25 OR 召回并经三段短事务接入 `/v1/rerank`，补充 `get_job_status` MCP 工具与 `GET /admin/traces/{trace_id}` 纯 API 联合观测和引用可追溯闭环。

## 文档

- [目标设计](docs/DESIGN.md)：核心抽象、协议层、身份与权益、能力层、数据模型与演进规则。
- [MVP 与演进路线](docs/MVP.md)：v1.0 的范围与里程碑、预留的接缝、之后各版本的目标。
- [协作约定](AGENTS.md)：文档维护规则、提交与 PR 约定。

## 运行

安装 Docker Compose v2.24.0 或更新版本。使用示例配置入库时，先在宿主机的 `18080` 端口提供 OpenAI 兼容的 `BAAI/bge-m3` embedding 服务，或挂载配置以指向可访问的 1024 维 BGE-M3 服务。在仓库根目录执行以下命令。

```bash
docker compose -f deploy/docker-compose.yml up --build
open http://localhost:8080/ui
curl -i localhost:8080/healthz
curl -i localhost:8080/readyz
docker compose -f deploy/docker-compose.yml exec kb python -m kb_service.healthcheck
docker compose -f deploy/docker-compose.yml exec postgres psql -U capgate -d capgate -c 'table capgate.projects'
```

Compose 等 ParadeDB（PG 17）健康，依次执行 `capgate` 与 `kb` 迁移，再启动网关和知识库。数据库保存在 `pgdata` 卷中，知识库原文件存储目录挂载 `kbdata` 卷。网关经 Compose 网络连接 `kb:50051`，知识库 gRPC 端口只在该网络内监听。网关管理调用与知识库回调使用同一个内部服务令牌。网关与知识库就绪后，打开面板的「文档」上传 Markdown、纯文本、HTML 或带文字层的 PDF。任务进入 `done` 后，可以预览生效版本的切块、标题路径与可用页码。容器内使用镜像附带的 `config.example.yaml`，运行配置可挂载到 `/app/config.yaml`；`deploy/.env` 可选，供运行时环境变量使用。开发库用户名和密码均为 `gw`，数据库端口只绑定本机。

### 双实例分布式运行（Redis + Kafka + Worker + Nginx）

需要验证多实例共享准入、异步批量结算、水位广播、定时对账与负载均衡排空时，使用独立的 [deploy/docker-compose.distributed.yml](deploy/docker-compose.distributed.yml)（保持单机 `deploy/docker-compose.yml` 零改动），启动 `postgres`、`redis`（`--maxmemory-policy noeviction`）、单节点 KRaft `kafka`（`apache/kafka:3.9.1`，默认 3 分区）、`migrate`、`worker`（启动自动建 topic、运行 `Relay`/`Settler`/`Rollup`/`Sweep`/`Reconcile` 并通过 `/app/worker -healthcheck-url=http://127.0.0.1:8081/readyz` 做就绪检查）、`capgate-a`/`capgate-b`（注入 `CAPGATE_INSTANCE_ID` 与 `CAPGATE_SETTLEMENT_MODE=async`）及 `nginx`（关闭流式缓冲、通过 `/app/capgate -healthcheck-url=http://127.0.0.1:8080/readyz` 就绪探针摘除）：

```bash
docker compose -f deploy/docker-compose.distributed.yml up --build -d
curl -i http://127.0.0.1:8080/nginx-health
curl -i http://127.0.0.1:8080/readyz
curl -i http://127.0.0.1:8080/admin/reconcile
```

可选环境变量：`CAPGATE_CONFIG_PATH` 覆盖挂载到 `/app/config.yaml` 的配置文件路径，`CAPGATE_SETTLEMENT_MODE`（默认 `async`，可切回 `sync` 对照）、`CAPGATE_KAFKA_BROKERS`（默认 `kafka:9092`）、`CAPGATE_DISTRIBUTED_PORT`（默认 `8080`）、`CAPGATE_PG_PORT`（默认 `5432`）、`CAPGATE_BENCHSTUB_PORT`（默认 `19090`）调整运行参数与宿主机监听端口。附加 `--profile bench` 可同步拉起本地可控压测桩 `benchstub`（`cmd/benchstub`）以在压测中剥离外网抖动。

### 从 0.3.0 升级到 0.4.0

ParadeDB 需要用自己的镜像初始化新卷，以安装扩展并使用新镜像的排序规则。0.3.0 的 pgvector 数据卷仅由旧镜像打开。需要保留历史请求时，在 0.4.0 仓库根目录执行以下步骤。将旧 Compose 文件路径、旧项目名和新项目名换成实际值。新项目须使用尚未初始化的 `pgdata` 卷。

```bash
set -e
umask 077
old_compose=/path/to/0.3.0/deploy/docker-compose.yml
old_project=deploy
new_project=gateway040
dump=./gateway-0.3.0.dump

# 停止旧网关写入，用 0.3.0 镜像的 pg_dump 导出整个 gw 数据库。
docker compose -p "$old_project" -f "$old_compose" stop gateway
docker compose -p "$old_project" -f "$old_compose" up -d --wait postgres
docker compose -p "$old_project" -f "$old_compose" exec -T postgres \
  pg_dump -U gw -d gw -Fc > "$dump"
docker compose -p "$old_project" -f "$old_compose" stop postgres

# 首先只启动 ParadeDB，在启动 migrate 前恢复 gw schema 和 goose 版本表。
docker compose -p "$new_project" -f deploy/docker-compose.yml up -d --wait postgres
docker compose -p "$new_project" -f deploy/docker-compose.yml exec -T postgres \
  pg_restore -U gw -d gw --single-transaction --no-owner --no-privileges < "$dump"

# 在启动服务前完成下文的自定义配置更新。
docker compose -p "$new_project" -f deploy/docker-compose.yml up -d --build --wait
curl --retry 10 --retry-connrefused -fsS http://localhost:8080/readyz
docker compose -p "$new_project" -f deploy/docker-compose.yml exec kb python -m kb_service.healthcheck
```

恢复会保留 `public.goose_version_capgate`，这样 `migrate` 从旧库的网关迁移位置继续，再执行知识库迁移。网关就绪后可在 `/admin/requests` 查看旧记录。保留备份和旧卷，回退时先停止新项目，再用原 0.3.0 Compose 文件和项目名启动旧服务。回退后旧库的请求历史截止于导出时刻。无需保留数据的开发环境可以直接用新项目名初始化，再启动服务。

继续挂载自定义的 0.3.0 网关配置时，在现有 `auth` 中加上 `kb_service_token_env: CAPGATE_KB_SERVICE_TOKEN`。再按 [配置示例](config.example.yaml) 加入 `protocol: embedding` 的上游，以及使用该上游的 `embed-default` 能力，配置可达的 1024 维 embedding 模型。如果只运行模型网关，可继续使用原 0.3.0 配置，用 `CAPGATE_KB_ADDRESS= docker compose -p "$new_project" -f deploy/docker-compose.yml up -d --build gateway` 清空知识库地址并只启动网关及其迁移依赖。

### 从 0.4.0 升级到 1.0.0

沿用 0.4.0 的 Compose 项目名、`pgdata` 和 `kbdata` 两个卷，在 1.0.0 目录按上面的运行命令重建并启动服务。迁移为知识库块追加重叠长度列。知识库启动后会从保留的原件恢复旧文档的重叠长度；恢复期间仍可按块读取，检索遇到待恢复数据时提示稍后重试。

如果同一文档持续无法检索，用 `docker compose -f deploy/docker-compose.yml logs kb` 查看恢复失败的版本及原因，并确认挂载了对应的原件卷。回退时用同一项目名和数据卷启动 0.4.0 服务，保留新增列。回退期间写入的文档会在下次启动 1.0.0 后恢复重叠长度。

### 从 1.0.0 升级到 1.1.0

沿用 1.0.0 的 Compose 项目名、`pgdata` 和 `kbdata` 两个卷，在 1.1.0 目录执行 `docker compose -f deploy/docker-compose.yml up -d --build` 即可。`migrate` 依次追加 `migrations/00004_auth_plans_grants.sql`（创建 `plans`、`api_keys`、`kb_grants` 并为既有 `me`/`svc:kb` 回填默认套餐，为 `requests` 追加可空计费与 `tool_call_id` 列）与 `kb/migrations/00005_version_pending_tags.sql`（为 `document_versions` 追加可空 `pending_tags` 列）。

默认 `auth.mode=single_user` 下既有配置无需修改即可继续运行；如需启用多租户模式，在配置中设置 `auth.mode: api_key`、独立 `auth.admin_token_env`、非默认 `KB_SERVICE_TOKEN` 与 `auth.delegation` Ed25519 私钥/当前 `key_id`，并在知识库侧设置 `KB_AUTH_MODE=api_key` 与 `KB_DELEGATION_PUBLIC_KEYS`。回退时直接启动 1.0.0 服务即可，保留已追加的向后兼容表与可空列。

### 从 1.1.0 升级到 1.2.0

沿用 1.1.0 的 Compose 项目名、`pgdata` 和 `kbdata` 两个卷，执行 `docker compose -f deploy/docker-compose.yml up -d --build` 即可。`migrate` 依次追加 `migrations/00005_wallets.sql`（创建 `capgate.wallets`、`capgate.wallet_entries`，为存量消费者回填 `0` 余额钱包并建立两段态清扫部分索引）与 `migrations/00006_outbox_rollup.sql`（创建 `capgate.outbox`、`capgate.usage_daily`、`capgate.processed_events`、`capgate.dlq_messages`、`capgate.entitlement_epoch_seq` 及 `consumers`/`plans` 的 `entitlement_epoch` 列）。

默认 `auth.mode=single_user` 与 `settlement.mode=sync`（未配置 `redis.url` / `kafka.brokers`）下既有单机配置无需改动即可继续运行；如需启用 Redis 分布式准入与 Kafka 异步批量结算，按 [config.example.yaml](config.example.yaml) 或 [deploy/docker-compose.distributed.yml](deploy/docker-compose.distributed.yml) 配置 Redis（须启用 `--maxmemory-policy noeviction`）、Kafka 与 `cmd/worker`。回退时直接启动 1.1.0 服务即可，保留已追加的向后兼容表与列。

### 从 1.2.0 升级到 1.3.0

沿用 1.2.0 的 Compose 项目名、`pgdata` 和 `kbdata` 两个卷，执行 `docker compose -f deploy/docker-compose.yml up -d --build` 即可。`migrate` 追加 `migrations/00007_request_observations.sql`（创建 4 列旁路观测表 `capgate.request_observations`，并为内置 `default` 套餐追加 `get_job_status` 能力）。

既有 1.2.0 配置无需修改即可继续运行：知识库默认开启重排（`KB_RERANK_ENABLED=true`、`KB_RERANK_MODEL=rerank-default`），未配置 `rerank-default` 或重排上游不可达时检索自动降级回 RRF 顺序并在 `search_knowledge` 的 `diagnostics.degrade_reason` 记录原因；如需启用重排，按 [配置示例](config.example.yaml) 配置 `rerank-default` 能力。多租户模式下需给存量自定义套餐放行 `get_job_status` 时通过 `PUT /admin/plans/{id}` 更新能力集。回退时直接启动 1.2.0 服务即可，保留已追加的向后兼容旁路表。

### 本地开发

```bash
mise install
cp config.example.yaml config.yaml
docker compose -f deploy/docker-compose.yml up -d postgres migrate
export CAPGATE_DATABASE_URL='postgres://capgate:capgate@127.0.0.1:5432/capgate?sslmode=disable'
export CAPGATE_KB_SERVICE_TOKEN=local-kb-development
mise exec -- go run ./cmd/capgate
```

`CAPGATE_LISTEN`、`CAPGATE_INSTANCE_ID`（留空时运行时自动生成唯一实例 ID 用于 `entitlement.v1` 独立消费组 `capgate-<instance_id>`）、`CAPGATE_DATABASE_URL`、`CAPGATE_REDIS_URL`（以及 `CAPGATE_REDIS_*` 租约与缓存调优项）、`CAPGATE_SETTLEMENT_MODE`、`CAPGATE_KAFKA_BROKERS`（以及 `CAPGATE_KAFKA_*` / `CAPGATE_WORKER_*` 异步结算与 worker 调优项）、`CAPGATE_AUTH_STATIC_TOKEN`、`CAPGATE_AUTH_MODE`、`CAPGATE_AUTH_ADMIN_TOKEN_ENV`、`CAPGATE_AUTH_DELEGATION_PRIVATE_KEY_ENV`、`CAPGATE_AUTH_DELEGATION_KEY_ID`、`CAPGATE_AUTH_DELEGATION_OLD_PUBLIC_KEYS_ENV`、`CAPGATE_KB_ADDRESS` 覆盖 YAML 对应字段，空环境变量也参与覆盖。启动校验失败会退出并报告字段名。默认 `auth.mode=single_user`，`auth.static_token` 保护 `/v1/*`、`/mcp`、`/admin/*` 与 `/api/kb/*`，使用 `Authorization: Bearer <token>`；留空时放行并归属 default/me。`X-Client` 与 `X-Trace-Id`（缺省兼容解析 W3C `traceparent`）写入请求记录。`/healthz` 检查进程存活，`/readyz` 在两秒内检查 PostgreSQL（配置 Redis 时同步检查 Redis），`/metrics` 暴露 Prometheus 指标。响应头 `X-Request-Id` 与请求 context、JSON 请求日志共享新生成的 ID。

多租户模式设置 `auth.mode: api_key`，将 `auth.admin_token_env` 指向保存管理员凭证的环境变量，并配置 `auth.delegation`（私钥环境变量 `private_key_env`、当前 `key_id` 与可选轮换期旧公钥映射环境变量 `old_public_keys_env`）。管理员凭证与知识库服务令牌分别配置。管理员通过 [`/admin` JSON API](docs/DESIGN.md#104-admin-只读接口-v10json-管理接口-v11-起) 创建项目、套餐和消费者，然后为消费者签发 API Key。

执行上述命令后，在另一个终端启动本地知识库进程。知识库进程使用 `KB_DATABASE_URL`、`KB_SERVICE_TOKEN`、`KB_STORAGE_DIR` 和 `KB_GATEWAY_URL`。`KB_LISTEN` 默认是 `127.0.0.1:50051`。多租户模式下额外设置 `KB_AUTH_MODE=api_key` 与 `KB_DELEGATION_PUBLIC_KEYS`（JSON 对象映射 `kid -> PKIX PEM/base64 Ed25519 公钥`，支持轮换期多公钥）；默认 `single_user` 零配置向后兼容。gRPC 请求（含健康检查）在 metadata 中发送 `authorization: Bearer <令牌>`，多租户业务 RPC 额外携带网关签发的 `x-delegation` 委托令牌。Compose 在未设置 `KB_SERVICE_TOKEN` 时使用开发令牌 `local-kb-development`，门锁启用时网关拒绝该值。配置门锁时，在运行 Compose 的环境中设置自选的 `KB_SERVICE_TOKEN`，Compose 把同一个值传给两端。直接运行网关时，`kb.address` 默认指向本地知识库，`CAPGATE_KB_SERVICE_TOKEN` 必须与知识库的 `KB_SERVICE_TOKEN` 相同。仅启用模型网关时，将 `kb.address` 与 `auth.kb_service_token_env` 留空。

```bash
export KB_DATABASE_URL='postgres://capgate:capgate@127.0.0.1:5432/capgate?sslmode=disable'
export KB_SERVICE_TOKEN=local-kb-development
export KB_STORAGE_DIR=./kbdata
export KB_GATEWAY_URL=http://127.0.0.1:8080
PYTHONPATH=kb:kb/generated mise exec -- uv run --project kb --locked python -m kb_service
```

知识库进程同时运行 gRPC 服务与两个入库 worker。客户端应先提交上传元数据和父请求 ID，再以小于 gRPC 单帧限制的分片传输 Markdown、纯文本、HTML 或带文字层的 PDF。单文件上限为 10 MiB。文件解析、结构分析与切块在同一子进程执行，`KB_PARSE_TIMEOUT_SECONDS`（默认 120）限定时长，Linux 上 `KB_PARSER_MEMORY_MIB`（默认 512）限定地址空间。主进程以 `KB_PARSER_OUTPUT_MIB`（默认 32）限制回传的字节数，超限时任务失败。`CreateDocument` 返回 `job_id` 后，用 `GetJob` 查询入库结果。`List` 返回生效版本和最新任务，`Read` 根据 `kb://<path>` 分块读取生效正文。worker 使用 `KB_GATEWAY_URL` 调用网关的 `embed-default`，原文件保存在 `KB_STORAGE_DIR`。检索在召回与装载两个短事务之间经网关 `rerank-default` 重排候选，重排未配置、超时或出错时保留融合顺序并在 `search_knowledge` 的 `diagnostics.degrade_reason` 记录原因；`KB_RERANK_ENABLED`（默认 `true`）与 `KB_RERANK_MODEL`（默认 `rerank-default`）可关闭重排或改指其他能力，Compose 未透传这两项，容器内使用默认值。

单实例知识库在接受上传前回收存储目录中遗留的 `.upload-*` 暂存文件。运行期间定时清理过期的软删文档、旧版本块和无引用原文件。`KB_CLEANUP_RETENTION_SECONDS` 默认 `604800`（7 天），`KB_CLEANUP_INTERVAL_SECONDS` 默认 `3600`（1 小时）。两项均使用正整数秒。

`mise run proto:generate` 更新 Go 和 Python 绑定。`mise run check` 使用 Docker 跑 Go 和知识库的真实数据库集成测试，同时检查 lint、契约生成一致性与 CI 规则。

前端开发在 `web/` 执行 `npm ci && npm run dev`，开发服务器将 API 请求代理到 `:8080`。`npm run typecheck && npm run build` 检查并生成嵌入产物，随后重新编译 Go。只有占位文件时 Go 仍可编译，`/ui` 返回 503 并提示构建命令。

[配置示例](config.example.yaml) 中的 `chat-default` 依次使用 Chat、Responses 两个候选，`responses-default` 使用单个 Responses 候选，均调用 Command Code 的 DeepSeek Flash。调用前将 `COMMANDCODE_API_KEY` 注入环境。Chat 和 Responses 入口支持流式和非流式，同协议校验后透传并替换模型，跨协议经 IR 转换。

`embed-default` 经非流式 `POST /v1/embeddings` 调用 1024 维的 `BAAI/bge-m3`，`rerank-default` 经非流式 `POST /v1/rerank` 调用 `BAAI/bge-reranker-v2-m3`。示例的 `base_url` 面向 Compose：网关容器经 `host.docker.internal` 访问宿主机端口（Compose 为网关声明了 `host-gateway` 映射，Linux 上同样可用）；直接在宿主机运行网关时改为 `127.0.0.1`。示例的 BGE 上游未设 `api_key_env`，网关不发送 `Authorization`；服务开启鉴权时为该上游设置 `api_key_env` 并注入对应环境变量。`GET /v1/models` 列出能力名（多租户模式按套餐过滤），调用入口按能力种类与套餐校验模型。

启用知识库回调时，将 `auth.kb_service_token_env` 设为保存内部服务令牌的环境变量名，例如 `CAPGATE_KB_SERVICE_TOKEN`。网关启动时读取令牌。启用门锁后，服务令牌必须是有别于门锁和开发默认值的非空值。门锁令牌供外部客户端与面板使用，内部服务令牌供 gRPC 和知识库回调使用。知识库回调时用该令牌做 Bearer 认证，并传入 `X-Parent-Request-Id`。请求详情可查看归属、调用方、尝试结果及子请求，父子请求 ID 均可点击跳转。

代理按候选顺序最多尝试三次。首个有效内容前暂存响应，连接失败、429、5xx 或提前断流等故障触发回退，400 等上游请求错误直接返回。流式有效内容提交后发生断流时，代理按客户端协议发送错误帧。每个上游 ID 的 `max_concurrency` 限制进程内在途尝试数。容量满时跳过该候选，全部候选因容量满跳过时返回 429 `upstream_capacity`。

```bash
curl -N localhost:8080/v1/chat/completions -H 'Content-Type: application/json' \
  -d '{"model":"chat-default","messages":[{"role":"user","content":"Hello"}],"stream":true}'
```

## 包地图

| 路径 | 职责 |
| --- | --- |
| `cmd/capgate` | 配置、日志、连接池、`entitlement.v1` 广播订阅、HTTP 服务的显式组装、`-healthcheck-url` 探针子模式与停机 |
| `cmd/worker` | 启动自动建 topic，运行 Outbox Relay、分区串行批量 CTE 结算（Settler）、日汇总（Rollup）、带 `pg_try_advisory_lock` 的请求清扫与每分钟对账、轻量 `/healthz`/`/readyz` 监听及优雅停机 |
| `cmd/benchstub` | 仅标准库的本地可控压测桩（Chat/Responses SSE 与非流式、embedding、rerank、延迟覆盖与 `/stats` 并发统计） |
| `internal/config` | YAML、环境变量覆盖、类型解析与边界校验 |
| `internal/call` | 调用、尝试与结构化 Outcome 契约 |
| `internal/route` | 能力名到候选列表的静态路由 |
| `internal/affinity` | 基于 `prompt_cache_key` / `trace_id` / IR 前缀指纹的软前缀缓存亲和提示（单机 LRU + 多实例 Redis fail-open） |
| `internal/protocol` | Chat、Responses、embedding、rerank 协议名与 /v1 共用的 JSON 错误写出 |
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
| `internal/metrics` | 有限基数 Prometheus 指标注册与 `/metrics` 暴露 |
| `internal/identity` | 默认用户、API Key（含 L1/L2 缓存、有界负缓存、单调水位表与 `cache_set_if_fresh.lua` 防旧读回填）与内部服务身份解析、Principal 的 context 存取 |
| `internal/entitlement` | 多租户套餐、文档授权快照、L1/L2 权益缓存（继承 L2 剩余 TTL）、`entitlement.v1` 独立消费组订阅与 `advance_watermark.lua` 单调水位推进、委托实时复核 |
| `internal/delegation` | 单跳 EdDSA 委托令牌签发、验签、密钥轮换与三态 ACL 构造 |
| `internal/pricing` | 微单位费率快照与计费计算 |
| `internal/wallet` | 消费者钱包余额、幂等充值、同事务扣费与账实不变量校验 |
| `internal/outbox` | 事务 Outbox 写入、`usage.v1` 与 `entitlement.v1` 事件契约、幂等 Kafka producer 与 `FOR UPDATE SKIP LOCKED` Relay |
| `internal/outbox/kafkatest` | 测试启动单节点 KRaft Kafka 容器与 topic 初始化助手 |
| `internal/settle` | 按分区串行批量 CTE 钱包结算、`settle.lua` Redis 修复、连续前缀提交与确定性 DLQ |
| `internal/rollup` | 独立消费组去重（`capgate.processed_events`）累加 `capgate.usage_daily` 与管理查询 |
| `internal/reconcile` | 独立连接 `pg_try_advisory_lock` 防重扫对账任务（账实差、未结算终态、outbox 积压、DLQ 计数与 `SCAN` + `settle.lua` Redis 修复） |
| `internal/requestid` | 请求 ID 的 context 存取 |
| `internal/admin` | 请求列表、含子请求的详情、能力只读、日汇总与对账查询（`/admin/reconcile`）及多租户管理（含事务性 `entitlement.v1` 出站、幂等充值、单条 DLQ 精确重放）JSON 接口，以及按项目隔离的 `GET /admin/traces/{trace_id}` 联合聚合 |
| `internal/ledger` | 请求与尝试持久化、两段态与终态乐观锁、事务内结算钩子与带 `pg_try_advisory_lock` 的过期清扫 |
| `internal/observe` | 请求结束后的旁路观测写入（`capgate.request_observations`）、流式 `kb://` 引用提取与按 `trace_id` 的 `/v1 × /mcp` 联合聚合 |
| `internal/pg` | 单个 GORM 连接池 |
| `internal/pg/pgtest` | 测试启动真实 PostgreSQL 并执行迁移 |
| `internal/ui` | 嵌入静态资源、SPA 深层路径回落与 /ui 挂载 |
| `internal/server` | Gin 路由与认证/委托中间件、/v1、/mcp 与文档管理入口、Trace 解析、请求日志与健康检查 |
| `internal/tools/kb` | 知识库 gRPC 连接、内部服务令牌、委托 metadata 透传、调用时限与上传分片 |
| `web` | 控制面板请求列表、详情、能力页、文档页与令牌认证，Vite 开发与构建 |
| `proto/knowledge/v1` | 网关与知识库的 gRPC 契约 |
| `internal/gen/knowledge/v1` | 生成的 Go Protobuf 类型和 gRPC 客户端绑定 |
| `kb/kb_service` | Python gRPC 服务、EdDSA 验签与显式 ACL（`auth.py`）、异步解析切块与 embedding、版本发布和延后清理 |
| `kb/generated/knowledge/v1` | 生成的 Python Protobuf 类型和 gRPC 服务绑定 |
| `kb/migrations` | 知识库 schema、扩展与检索索引 |
| `migrations` | 网关纯 SQL 迁移与基础数据 |
| `deploy` | 网关、Worker、知识库、迁移与压测桩镜像、单机与双实例分布式 Compose 及 Nginx 编排 |
| `scripts` | CI 范围、迁移只追加、汇总判定及行为测试 |

后续业务包与版本范围见 [目标目录](docs/DESIGN.md#12-目录结构) 与 [演进路线](docs/MVP.md#4-演进路线)。

## 知识库 MCP 接入

Agent 连接 `http://127.0.0.1:8080/mcp`，使用 Streamable HTTP。启用门锁时，将门锁令牌放入客户端进程的 `CAPGATE_MCP_TOKEN` 环境变量。知识库工具及其返回字段见 [工具契约](docs/DESIGN.md#64-工具设计-v10任务查询与结构化诊断-v13)。

**pi 1.5.2** 在终端设置独立配置目录。已配置模型的 pi 实例可在自己的配置目录内执行同一个 `pi mcp add` 命令。

```bash
export PI_CODING_AGENT_DIR="$(mktemp -d)"
pi mcp add gateway --url http://127.0.0.1:8080/mcp \
  --bearer-token-env-var CAPGATE_MCP_TOKEN --exposure direct
pi mcp list
```

**Codex CLI 0.171.0** 可在 Codex 配置目录创建 `gw-kb.config.toml`，按需加入已有的模型配置。

```toml
[mcp_servers.gateway]
url = "http://127.0.0.1:8080/mcp"
bearer_token_env_var = "CAPGATE_MCP_TOKEN"
```

运行 `codex --profile gw-kb mcp get gateway` 查看配置，随后用 `codex --profile gw-kb` 启动。仅测试 MCP 时也可先将 `CODEX_HOME` 指向一个独立目录，再将 profile 放在该目录。门锁留空时，pi 可省略 `--bearer-token-env-var`，Codex 可省略 `bearer_token_env_var`。

让 Agent 调用 `list_knowledge` 浏览根目录。工具请求可在面板中按工具名查阅。调用 `save_knowledge` 后可用 `get_job_status` 传入返回的 `job_id` 查询入库任务，任务完成后文档即可检索。

## Codex 接入

Codex CLI 0.169.0 用 `codex --profile gw` 加载 `gw.config.toml` profile：

```toml
model = "chat-default"
model_provider = "gw"
web_search = "disabled"
model_reasoning_effort = "low"

[model_providers.gw]
name = "Gateway"
base_url = "http://127.0.0.1:8080/v1"
wire_api = "responses"
http_headers = { "X-Client" = "codex@mac" }

[features]
apps = false
multi_agent = false
goals = false

[agents]
enabled = false
```

基础配置中启用的 MCP 服务器需在该 profile 的对应 `mcp_servers.<名称>` 表设置 `enabled = false`，保留服务器原有 transport 配置；用 `codex --profile gw mcp list` 检查。该 profile 使用本地文件工具完成多轮调用；内置搜索与 namespace 工具返回 400 unsupported_feature。配置门锁令牌时再为 provider 配置认证环境变量。

`POST /v1/responses` 共享 `/v1` 身份校验，支持流式与非流式；调用 Chat 上游时经 IR 转换，调用 Responses 上游时校验后透传并强制 store:false。支持范围和字段取舍见 [协议映射](docs/DESIGN.md#42-两种协议的映射要点)。
