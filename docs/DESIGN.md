# AI 能力网关目标设计

本文是全部版本完成后的目标设计。MVP 的范围、里程碑、预留的接缝和版本顺序见 [MVP.md](MVP.md)。标题后的 `[v1.x]` 表示该部分在哪个版本落地。

## 1. 定位

### 1.1 它做什么

一个用 Go 写的能力网关。Agent 循环留在客户端或产品里，循环要调用的、有成本的能力都挂在网关后面：

- **模型**：OpenAI Chat Completions 和 Responses 两种协议入口，流式按 token 计量；默认连接同一第三方平台 Command Code 的 Chat 与 Responses 两个上游条目，其他供应商通过配置加入。
- **工具**：经 MCP 暴露。知识检索（RAG 服务）是一种工具，转售的第三方 API（例如 1000 次 5 美元的搜索 API）也是一种工具，按次计量。

每次调用走同一条管线：

```text
认身份 → 查权益 → 准入（并发租约 + 余额预留）→ 调用能力 → 结束记账 → 异步结算
```

新增一种能力只需在配置里声明它的协议和价格，再写进某个套餐，管线保持不变。这是检验抽象的标准。

### 1.2 两种部署形态

| 形态 | 版本 | 身份来源 | 典型用户 |
| --- | --- | --- | --- |
| 自部署 | v1.0 | 默认项目的默认用户；可选的共享访问令牌只做门锁；`X-Client` 请求头只用于在记录里区分客户端 | 一个人的 pi、Codex、脚本共用一个网关和一个知识库 |
| 中台 | v1.2 | 项目内的用户各有 API Key（之后可加 JWT）；管理员配置每个用户的能力和文档权限 | 一家公司或一个开发了 App 的人，不想自建模型接入、计费、观测和知识库 |

两种形态共用一个 `IdentityResolver` 接口，输出同一个 `Principal`，管线后面的部分只认 `Principal`。

### 1.3 关键技术点

| 技术 | 落在哪里 | 解决的问题 |
| --- | --- | --- |
| Redis + Lua | 准入：并发租约、余额预留、权益缓存 | 多实例共享并发上限；实例崩溃后占用自动回收；准入在一次原子执行里完成 |
| PostgreSQL 事务 | 请求终态与 outbox 同事务；结算批次内插入扣费流水与扣余额同事务 | 记账和发消息要么都发生、要么都不发生；重复投递只扣一次 |
| Outbox + Kafka | 用量事件、权益变更事件 | 热路径只做追加写；钱包热点行改为按消费者分区串行批量更新；下游可以独立扩展和重放 |
| 协议 IR | Chat Completions ↔ IR ↔ Responses | 两种协议互转，首包判断、回退、计量只针对 IR 写一次 |
| 委托令牌 | 网关 → 知识库 → 网关 | 知识库代用户调用 embedding 和 rerank，费用记到用户名下，知识库无法冒用他人身份 |
| Agentic RAG | 知识库服务 + MCP 工具 | 异步入库、混合召回、重排、上下文装载；工具按 Agent 的使用方式设计；评测同时看质量与网关侧的成本和延迟 |

准入与结算沿用秒杀场景的常见做法：Redis Lua 判断资格并预扣 → 消息异步落库 → 唯一索引防重。这里在三处往前走：消息从 Redis Stream 换成 outbox + Kafka，消息与账本同事务提交；预留是估算值，结束后按实际用量补差；并发槽借出后要归还，用带到期时间的租约应对归还方崩溃。

### 1.4 不做

Agent 循环与编排、项目之上的组织层级与细粒度 RBAC、真实支付（充值由管理接口完成）、Anthropic Messages 与 Gemini 协议、Responses 的服务端会话状态、熔断器。知识库是独立的 Python 服务，实现完整的 RAG 链路（第 6.3–6.6 节），以 MCP 工具的形式挂在网关后面。

## 2. 核心抽象

### 2.1 对象

- **Project**：租户。一家公司、或一个开发了 App 的人对应一个项目；项目里有用户、文档和能力配置。自部署形态只有一个默认项目 `default`。
- **Principal**：一次请求的调用方，字段 `project_id`、`consumer_id`、`kind`（`client | end_user | service`）、`plan_id`。
- **Consumer**：项目里的用户，是账本、钱包、配额和文档权限的归属单位。自部署形态下是默认用户 `me`，中台形态下是一个终端用户。
- **Plan**：一组能力及各自的并发上限、TPM，以及是否强制余额（`enforce_balance`）。文档权限按用户单独授权（`kb_grants`），不放在套餐里。
- **Capability**：配置里声明的一种可调用能力，带 `kind`（`chat | embedding | tool`）、计量单位和价格。

### 2.2 不变量

1. 发现和执行查同一份权益：`/v1/models` 和 `tools/list` 列出的就是这个 Principal 的套餐里有的能力，`tools/call` 和模型调用按同一份权益放行。
2. 每个通过准入的请求在 PG 里有且只有一行 `requests`，最终恰好产生一条扣费流水（`wallet_entries.request_id` 唯一）。
3. 任一时刻，一个消费者在途请求数不超过套餐的并发上限 [v1.3]，一个上游账户的在途尝试数不超过它的 `max_concurrency`。0.3.0 在单个网关进程内按上游 ID 执行上游限制；v1.3 起由共享租约覆盖所有网关实例。
4. 钱包余额 = 充值合计 − 扣费合计，可以随时用一条 SQL 校验。
5. 透支有上界：只在实际用量超过预留量时发生，单次超出量受 `max_tokens` 约束。
6. 知识库只返回调用方读授权内的内容；知识库代用户发起的子调用只能使用委托令牌列出的能力，费用记到令牌的 `sub` 名下。

### 2.3 一次请求的生命周期

下图是 v1.4 之后的完整形态。v1.0 只有第 1 步的默认身份、第 3–5 步（结束事务只更新 `requests`），Redis 从 v1.3 引入，Kafka 从 v1.4 引入。

0.3.0 在路由成功后插入一行 `running` 请求。候选循环在进程内获取并释放上游槽，保留按顺序发起的尝试及最终结果。请求结束时，在同一事务内插入全部尝试并更新请求终态。

```text
gw 实例                                 Redis                    PostgreSQL               Kafka / worker
───────                                 ─────                    ──────────               ──────────────
1 解析身份、读权益（本地缓存 → Redis → PG）
2 准入 Lua ───────────────────────────▶ 消费者租约 + 余额预留
3 INSERT requests(running) ─────────────────────────────────────▶
4 每次尝试：上游租约 Lua ─────────────▶ 上游租约
  调上游、转发流、写 attempts ──────────────────────────────────▶
5 结束事务 ─────────────────────────────────────────────────────▶ UPDATE requests 终态
                                                                  INSERT outbox(usage)
6 结束 Lua ───────────────────────────▶ 预留改为实际金额、释放租约
                                                                  relay 取 outbox ─────▶ usage.v1
                                                                                        settler 消费
                                                                  INSERT wallet_entries ◀─┘
                                                                  UPDATE wallets
7 settler 结算 Lua ◀───────────────────────────────────────────── 删除挂起项、刷新余额快照
```

## 3. 架构

```text
客户端（Codex / pi / App）、控制面板（浏览器）
   │ /v1  /mcp  /ui  /api  /admin                     ┌──▶ 模型供应商 A / B（Chat 或 Responses 协议）
   ▼                                                  │
┌────────────┐   ┌────────────┐                       ├──▶ 第三方 HTTP API（搜索…）
│   gw-a     │   │   gw-b     │ ──────────────────────┤
└─────┬──────┘   └─────┬──────┘                       └──▶ kb 服务（Python，gRPC）── /v1 回调 ──▶ gw
      │                │
      ├──── Redis ─────┤   租约、预留、权益缓存
      │                │
      └── PostgreSQL ──┘   requests、attempts、outbox、wallets、wallet_entries、usage_daily
              │
              ▼  outbox relay
            Kafka  ── usage.v1 ──────▶ settler（扣余额）、rollup（日汇总）
                   ── entitlement.v1 ▶ 每个 gw 实例（删权益缓存）
```

进程：

- `cmd/gateway`：对外入口，部署两个实例 gw-a 和 gw-b。控制面板的静态资源打包在这个二进制里。
- `cmd/worker`（v1.4）：outbox relay、settler、rollup、请求清扫，可以起多个实例。v1.4 之前，清扫在网关进程内定时执行。
- `cmd/fakeupstream`（v1.4）：可控故障的假上游，同时提供 Chat 与 Responses 两种协议，以及一个按次计费的假搜索 API。v1.0 在 Go 测试内回放真实录制的流并注入故障，整体验收使用真实上游。
- `kb/`（Python）：知识库服务，包含 gRPC 服务端和入库 worker，经网关 `/v1` 调用 embedding 与 rerank。

两个网关实例是 Redis 租约存在的理由：滚动升级时旧实例还在跑长时间的流式请求，新实例已经开始接新请求，两边必须看到同一个上游账户的并发数。单实例时进程内信号量就够用。

### 3.1 健康检查与优雅停机 [v1.0；配合负载均衡排空 v1.3]

- `/healthz`：进程存活即返回 200，供容器重启策略使用。
- `/readyz`：0.1.0 检查 PG，探测超时为 2s；PG 可达返回 200，否则返回 503。0.1.0 排空时返回 503；v1.3 加入 Redis 探测，供负载均衡摘除实例。

HTTP 生命周期由 [server.Lifecycle](../internal/server/lifecycle.go) 持有排空状态、请求时限、根 context 和在途 handler 计数；[shutdown](../cmd/gateway/main.go) 按以下顺序协调停机。关闭连接后继续等待 handler 的独立限时记账完成，随后关闭连接池。

网关收到 SIGTERM 后按顺序执行：

1. 标记为排空中，`/readyz` 改为返回 503，等待负载均衡摘除（默认 5s）。
2. 调用 `http.Server.Shutdown`：停止接受新连接，等待在途请求结束。流式请求的 handler 返回前连接都算活跃，所以 Shutdown 会等它们输出完。
3. 超过排空上限（默认 120s）后取消剩余请求的 `context`，已输出的请求按断流记为 `broken_after_output`，尚未输出的记为 `upstream_failed`。
4. 0.1.0 等待 handler 完成独立限时记账后关闭 PG；清扫任务随停机取消并等待退出。0.3.0 的上游槽由候选循环随尝试退出释放。v1.3 由 Redis 租约接替；v1.4 的 worker 停机另需关闭 Kafka 消费者并提交 offset。

[配置示例](../config.example.yaml) 维护生命周期默认值，[配置校验](../internal/config/) 维护允许范围。请求时限同时限定请求 context 与清扫年龄。Compose 的停机宽限覆盖就绪等待和排空时限；自定义这两个时限时同步调整 [Compose](../deploy/docker-compose.yml) 的宽限。

worker 收到 SIGTERM 后停止拉取，处理完当前批次并提交 offset 再退出。

## 4. 协议层 [v1.0]

### 4.0 同协议透传 [Chat 0.1.0，Responses 0.2.0]

[Chat](../internal/server/chat.go) 与 [Responses](../internal/server/responses.go) 分别提供解析、错误码与调度请求。两者共用 [入口流程](../internal/server/v1.go)，依次限长读取、解析校验、查找候选、开始记账、调度、写入终态并记录 `call` 日志。解析错误的 message 保留字段位置。入口协议、原始字节、IR 与 custom 表组成请求值。[候选调度](../internal/proxy/dispatch.go) 按候选独立构造上游正文，请求值在候选之间保持不变。SSE 按行读取、空行结束一帧并 Flush，Chat 以 `[DONE]` 标记正常结束，Responses 以 response.completed 或 response.incomplete 标记正常结束；EOF 提前出现记为 broken_stream。选定的同协议响应保留上游状态与正文；流式有效内容边界和失败交付见 §4.3。

HTTP Client 整体超时为零；Transport 等响应头上限 60 秒；流读取有独立的 120 秒空闲计时器，收到一行后重置，超时取消上游 context。SSE 单行上限 8 MiB，超过上限（含 scanner 缓冲超限）记为 sse_line_too_large；一帧内各 data 行累计上限 8 MiB，上游一直不发空行分隔时内存有界，超过记为 sse_frame_too_large；流空闲到期记为 upstream_idle_timeout，其余读错误或缺少协议终止帧的 EOF 记为 broken_stream。流在读错误或 EOF 处留下的未以换行结束的尾部按 SSE 规则丢弃，不转发给客户端。入口请求体上限 32 MiB，超过上限返回 413，其他正文读取失败返回 400。两种读取失败都在 JSON 错误体的 message 中保留读取原因。客户端 context 取消会关闭上游请求，最终状态为 client_canceled；代理返回前关闭响应体并停止计时器。

[call 契约](../internal/call/call.go) 定义 Call、Attempt、Outcome 与内部传输原因 Status，持久化终态由 Attempt.Terminal 统一映射。Outcome 返回终态、可选 usage、可选首包观察时间、结束时间与 attempts；每次 attempt 包含上游、模型、协议、起止时间、HTTP 状态和用量。Attempt.FirstByteAt 由代理首次读到上游响应正文字节时设置，写入 attempts.first_byte_ms。Attempt.FirstOutputAt 与 Outcome.FirstOutputAt 由对应上游协议的旁路解码器首次产出 EventTextDelta、EventReasoningDelta 或 EventToolCallStart 时设置，写入 requests.first_output_ms。角色帧、空内容与纯 usage 帧到达时，首字节可已有值，首个有效内容时间保持为空。同协议非流式响应在完整正文解码时观察首个有效内容；跨协议请求统一读取上游流，通过 IR 收集后输出客户端整包。Attempt.Terminal 使用 FirstOutputAt 判定部分输出失败。usage 缺失保持 nil，流式使用上游提供的 usage 帧；网关对 Chat 上游的 stream:true 设置 stream_options.include_usage:true，保留其他 stream_options 字段，因为兼容上游依赖此选项才在流末报告 usage；usage 帧原样透传。报告用量时 usage_status=reported，否则 unknown。handler 在 DispatchCandidates 前创建请求记录，返回后用独立于客户端取消的 context 持久化 Outcome，代理层保持与账本解耦。身份与记账由入口组装。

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

Responses 工具参数按 output_index 归位，reasoning_summary_text 与 reasoning_text 的 delta 映射到 ReasoningDelta；其余 item/part 生命周期和 done 事件作为冗余状态忽略。completed 与 incomplete 才结束正常读取；缺少终止事件的 EOF 记为断流。终止 response 的 usage 用于计量；max_output_tokens、content_filter 分别对应 length、content_filter，正常含函数调用对应 tool_calls。failed 与 error 转为 EventError。

custom_tool_call 在流式 input.done 与整包 output 中统一转换为工具调用；input 封装为单字符串参数对象，正常结束原因对应 tool_calls。

Command Code 的 deepseek/deepseek-v4-flash 接受任意名称 custom 工具：echo（text 格式）实测返回 custom_tool_call，input 为 hello。因此 Responses 同协议保留 custom 工具原始请求；跨协议沿用 custom 与 function 的映射。

状态机先发 response.created、response.in_progress，再按首次出现顺序分配 output_index 和网关 item id。文本与 reasoning 类型切换时关闭旧 part 和 item；工具各自保持打开以接收交错参数，尾部 usage 到齐后关闭所有 item 并发 response.completed。length 与 content_filter 对应 response.incomplete。reasoning 使用 reasoning_summary_part 与 reasoning_summary_text 事件，Codex 实际显示推理摘要。sequence_number 从零递增；response id 由 request_id 派生。custom 参数完整到齐后解析 input，发 custom_tool_call_input.delta/done 与 custom_tool_call item，确保字符串转义和 Unicode 完整。

请求字段与历史规则：

- instructions 作为 system 消息；字符串 input 作为 user 消息。message 的 developer/system 归一到 system，input_text/output_text 和 input_image 映射到文本及图片 Part。
- 连续 function_call/custom_tool_call 归入同一 assistant 消息；call_id 对应 tool_call_id。custom 历史 input 封装为单字符串参数 input，工具结果转换为 tool 消息。两种协议解析工具结果时，只含图片的结果都先补一个空文本结果，调用标识由它携带（[ToolResultParts](../internal/protocol/ir/ir.go)）；构建上游请求时空文本块保留 `text` 字段。
- function 工具保留名称、描述、schema 和 strict；custom 工具转换为单 input 字符串参数的 function，原描述及 format 加入工具描述，调用编码回 custom_tool_call。参数到齐后不是完整的 `{"input": ...}` 对象（例如上游在输出上限处截断）时，该 custom_tool_call 以 incomplete 状态和空 input 输出，响应状态仍由结束原因决定。
- model、stream、max_output_tokens、temperature、top_p、parallel_tool_calls、tool_choice、reasoning.effort 映射到 IR。跨协议时 store 固定为 false，include、prompt_cache_key、client_metadata 和其他未知顶层字段丢弃；同协议保留原始字段，仅替换 model 并强制 store:false。
- previous_response_id 和内置工具（web_search、file_search 等），以及未知工具、item、content 类型返回 400 unsupported_feature。请求字段类型错误返回 400。
- reasoning input item 丢弃。Codex 回传的可读 summary 在真实多轮工具任务中丢弃后正常完成，保持无状态历史规则。

[Codex 请求录制](../testdata/responses/) 包含初始请求及两轮 function_call/function_call_output/reasoning 历史；请求文本中的本地路径和称呼已匿名化，prompt_cache_key 使用固定占位值。录制中的 function 工具映射，namespace 工具拒绝，gw profile 关闭应用、MCP、多代理和搜索后只发送本地函数工具。profile 配置见 [README](../README.md#codex-接入)。

候选耗尽或停止回退后，同协议非 2xx 沿用上游状态码与原始正文；跨协议非 2xx 由候选循环按客户端协议格式返回，沿用上游状态码，code 为 upstream_error，message 保留上游 error.message；最多读取 64 KiB 错误正文，提取 error.message，缺失时使用 HTTP 状态文本。上游 2xx 后读取失败（断流、空闲超时、行或帧超限）且客户端尚未收到任何字节时，返回 502 `upstream_error`，message 为失败原因；流式输出已开始时客户端保留已收到的部分，并收到 §4.1 定义的错误帧。解析错误通过 ErrUnsupportedFeature 分类，400 message 保留字段位置。网关保存请求与尝试元数据，响应内容由客户端携带历史。

对照：higress `plugins/wasm-go/extensions/ai-proxy/provider/claude_to_openai.go` 为每对协议写一个直接转换器，N 种协议需要 N² 个；IR 方案需要 2N 个编解码器。

### 4.3 回退规则 [0.3.0；分布式租约 v1.3]

- 能力声明有序候选，每个候选引用一个上游并指定模型；被引用的上游声明协议（`chat | responses`）。[候选调度](../internal/proxy/dispatch.go) 按顺序为每次尝试构造正文和选择协议路径，最多发起三次尝试，共用请求的整体时限。
- [暂存与提交](../internal/proxy/buffer.go) 在候选之间隔离响应头和正文。流式在首个有效内容处提交；非流式在整包就绪后交付。同协议的角色帧、空内容和纯 usage 帧可在首个有效内容前暂存；成功结束时，即使只有元数据也交付响应。
- [尝试分类](../internal/call/call.go) 统一驱动回退和记账。首个有效内容前的连接失败、响应头超时、429、5xx、提前 EOF、空闲超时、行或帧超限、缺失上游密钥记为 `retryable_error`，候选循环继续。400/401/403/404 等不可重试的上游 HTTP 错误记为 `fatal_error`，直接交付该错误。整体 deadline、客户端取消和停机结束候选遍历。
- 首个有效内容后停止回退。中断记为 `broken_after_output`，已提交的流按 §4.1 写客户端协议的错误帧。已报告的 usage 保留，缺失时记 `unknown`。客户端断开会取消上游请求，账本记录 `client_canceled` 与 `canceled`。
- [进程内槽](../internal/upstreamslots/slots.go) 在每次尝试前按上游 ID 非阻塞获取，尝试结束时释放。容量满时跳过该候选，跳过项无 attempt，也不计入三次上限。全部候选因容量满跳过时，按客户端协议返回 429 `upstream_capacity`，请求记 `rejected`，attempts 为空。有实际尝试时，候选耗尽后交付最后一次尝试的结果。v1.3 以 Redis 共享租约接替进程内槽。
- 请求的首个有效内容耗时以请求开始为基准，取最终尝试的观察时间。

## 5. 身份与权益 [默认身份 v1.0，完整 v1.2]

### 5.1 IdentityResolver

0.1.0 实现见 [internal/identity](../internal/identity/identity.go)：Principal 持有 ProjectID、ConsumerID，Resolver 返回身份与认证结果。DefaultResolver 以 SHA-256 定长摘要做常量时间比较；/v1 与 /admin 路由组统一挂载[认证中间件](../internal/server/auth.go)，验证通过后将 Principal 写入 request context，健康检查与 /ui 公开。以下为后续完整身份契约。

```go
type Principal struct {
    ProjectID  string
    ConsumerID string
    Kind       string // client | end_user | service
    PlanID     string
}

type IdentityResolver interface {
    Resolve(r *http.Request) (Principal, error)
}
```

| 实现 | 读取 | 找不到时 |
| --- | --- | --- |
| `default`（v1.0） | 配置了 `auth.static_token` 时校验 `Authorization: Bearer <token>`；否则不读任何凭证 | 令牌不符返回 401；通过后返回默认项目的默认用户，`X-Client` 只写进请求记录 |
| `api_key` | `Authorization: Bearer <key>`，sha256 后查 `api_keys` | 401；已撤销的 Key 同样 401 |
| `jwt`（第二阶段） | 校验产品方 JWKS，`sub` 映射 consumer，套餐取 claim | 401 |

服务身份（`kind=service`，例如知识库的 `svc:kb`）只能通过 `api_key` 解析。服务身份代用户发起调用时携带委托令牌，见第 5.3 节。

### 5.2 权益缓存 [v1.3；变更广播 v1.4]

权益 = 套餐内容 + consumer 状态（是否禁用）+ Key 状态。读取顺序：进程内 LRU（TTL 30s）→ Redis `ent:{consumer_id}`（TTL 10min）→ PG。

管理员修改套餐、禁用消费者或撤销 Key 时，在同一个 PG 事务里写入变更和一条 `entitlement.v1` outbox 事件，事件带递增的 `version`。每个网关实例用独立的 consumer group（`gw-<instance_id>`）消费这个 topic，收到事件后删除本地缓存和 Redis 缓存。缓存值带 `version`，回填时只写比现有更新的值，避免“删缓存后旧读请求把旧值写回”。这是“先更新数据库再删缓存”在多实例下的做法：删除靠广播送到每个实例，旧值回写靠版本比较挡住。

撤销的生效时间 = outbox relay 延迟 + Kafka 消费延迟，通常在 1 秒内。Kafka 不可用时，最晚在本地缓存 TTL（30s）后生效。

缓存的三个常见问题在这里都会真实出现：

| 问题 | 在网关里的样子 | 做法 |
| --- | --- | --- |
| 穿透 | 有人用随机伪造的 API Key 刷接口，每个 Key 都查不到缓存，每次都打到 PG | “Key 不存在”也写入缓存：`key:{sha256}` = `none`，TTL 60s |
| 击穿 | 一个套餐被修改后，用这个套餐的大量并发请求同时发现缓存失效，同时回源 | 进程内用 `singleflight` 按 `consumer_id` 合并回源，同一时刻每个实例只有一个请求查 PG |
| 雪崩 | 同一时间写入的大量缓存同时到期 | TTL 加 ±10% 随机抖动 |

### 5.3 代理调用：委托令牌 [v1.2]

0.4.0 起，知识库通过 `Authorization: Bearer <内部服务令牌>` 和 `X-Parent-Request-Id` 回调网关的 `/v1`。网关用 [配置](../config.example.yaml) 指定的环境变量读取令牌，识别调用方 `svc:kb`。服务身份必须提供一个存在的父请求 ID，已结束的父请求也可以归属子调用。网关继承父请求的 `project_id`、`consumer_id`，写入 `parent_request_id` 与 `caller_id`。缺少父请求头、父请求不存在或普通调用者携带该头时返回 400。v1.2 为多个用户引入下面的委托令牌。

门锁启用时，网关启动校验要求内部服务令牌与门锁及开发默认值均不同。开发默认值定义为 [DevelopmentKBServiceToken](../internal/config/config.go)，[Compose](../deploy/docker-compose.yml) 在未设置 `KB_SERVICE_TOKEN` 时回退到同一个值，配置测试校验两处一致。Compose 用 `KB_SERVICE_TOKEN` 向两端配置同一个自选令牌。

知识库处理一次检索时，要代用户调用网关的 embedding 和 rerank。这里有三个要求：费用记到发起检索的用户名下；知识库或泄露的服务 Key 不能把费用记到任意用户头上；知识库能代为调用的能力有限。

为此，网关在转发每次知识库工具调用或文档上传时，签发一个委托令牌（JWT，EdDSA 签名），放进 gRPC metadata `x-delegation`：

| claim | 含义 |
| --- | --- |
| `iss` | `gw` |
| `aud` | `svc:kb`，只有这个服务身份能使用该令牌 |
| `sub` | 承担费用的 consumer_id |
| `rid` | 父请求 id，子调用记为它的子请求 |
| `rp` / `rt` / `wp` | 可读前缀、可读标签、可写前缀：来自用户的文档授权，与本次请求的 `scope`、`tags` 取交集 |
| `caps` | 可代为调用的能力，例如 `embed-default`、`rerank-default` |
| `exp` | 检索类调用为 gRPC deadline + 5s；入库为 24h |

网关持有私钥，知识库只持有公钥：知识库能验证令牌、读取前缀，但无法签发新令牌。

知识库回调网关时带两样东西：`Authorization: Bearer <svc:kb 的 Key>` 证明“我是知识库”，`X-On-Behalf-Of: <委托令牌>` 说明“我替谁、做什么”。网关按以下顺序处理：

1. 用 API Key 解析出服务身份，它必须等于令牌的 `aud`。
2. 校验签名和 `exp`，请求的能力必须在 `caps` 里，否则返回 401 或 403。
3. 计费归属取 `sub`，`parent_request_id` 取 `rid`，`caller_id` 记为 `svc:kb`。
4. 准入：余额预留和 TPM 记在 `sub` 名下；并发租约占用**服务身份**的槽，不占用户的槽。父请求（工具调用）已经占着用户的一个槽，如果子调用也要用户的槽，在并发上限为 1 时父请求会等子请求、子请求会等父请求释放，形成死锁。服务身份自己的并发上限同时保护网关不被知识库的突发调用压垮。

入库令牌的有效期是 24h。任务重试超过这个时间时回调会被拒绝，任务标为 `failed`，需要用户重新上传。令牌不写进日志。

## 6. 能力层

### 6.1 模型 [v1.0；rerank v1.1；HTTP 工具 v1.2]

上游、候选顺序和并发配置以 [配置示例](../config.example.yaml) 为准。每项能力至少有一个候选。启动时校验引用、URL 和候选的协议种类。Chat 能力使用 Chat 或 Responses 上游，embedding 能力使用 embedding 上游。密钥通过 `api_key_env` 指向进程环境变量；不设 `api_key_env` 的上游（如未开启鉴权的自建服务）不发送 `Authorization`，设了但变量为空时该候选记为缺少密钥。候选并发行为见 §4.3。

Embedding 与 rerank 部署在自建 GPU 机器上的 OpenAI 兼容服务中，作为网关上游配置。0.4.0 的 `embed-default` 使用 `BAAI/bge-m3`（1024 维），示例为该上游配置一个并发槽。BGE 服务单次接收最多 256 条输入、请求体最多 2 MiB，满载返回 429 与 `Retry-After`。检索与入库争用并发槽的退避随 1.0.0 引入。

后续版本在同一个能力模型上扩展，新增的配置形状如下（上游与候选写法同配置示例）：

```yaml
capabilities:
  - name: chat-default
    kind: chat
    price: { input_per_mtok: 2000000, output_per_mtok: 8000000 }   # 微单位，1 元 = 1,000,000；v1.2 起用于计算成本
    candidates: [...]
  - name: rerank-default       # v1.1
    kind: rerank
    price: { per_call: 1000 }
    candidates:
      - { upstream: commandcode, model: BAAI/bge-reranker-v2-m3 }
  - name: web_search           # v1.2
    kind: tool
    price: { per_call: 5000 }
    http:
      method: GET
      url: https://search.example.com/v1/search
      query: { q: "{{.query}}", n: "{{.top_k}}" }
      api_key_env: SEARCH_API_KEY
    schema: { type: object, properties: { query: { type: string }, top_k: { type: integer } }, required: [query] }
```

v1.3 起上游的 `max_concurrency` 由所有网关实例共享的租约执行，余额纳入同一次准入。

金额统一用 int64 的微单位，避免浮点误差。请求结束时按当时的价格算出 `cost`，写进用量事件，价格变动不影响已发生的请求。

### 6.2 MCP [v1.0]

- 传输：MCP Streamable HTTP 的无状态模式，客户端 POST 一条 JSON-RPC，网关直接返回 `application/json`，不开 SSE 长连接，任一实例都能处理任一请求。

  ```go
  h := mcp.NewStreamableHTTPHandler(func(r *http.Request) *mcp.Server {
      p := identity.FromContext(r.Context())   // gin 中间件已解析好 Principal
      return buildServer(p)                    // 只注册这个套餐允许的工具
  }, &mcp.StreamableHTTPOptions{
      Stateless:                    true,      // 不读写 Mcp-Session-Id，每个 POST 一个临时会话；GET、DELETE 返回 405
      JSONResponse:                 true,      // 响应用 application/json
      PropagateRequestCancellation: true,      // HTTP 断开时取消工具 handler 的 context
  })
  ```

- `tools/list`：`getServer` 每个请求构造一个只注册了允许工具的 `mcp.Server`，列表天然就是过滤后的。构造开销是几次 map 写入，可以按 `plan_id + version` 缓存。
- `tools/call`：每个 POST 都重新解析身份和权益，套餐里没有的工具在这个 server 上不存在，SDK 直接返回未知工具错误。准入、记账、结算用 `server.AddReceivingMiddleware` 包住 `tools/call` 方法，所有工具共用一处（`kind=tool`，按次计价）。WeKnora 用 `mark3labs/mcp-go` 的 tool filter 加 handler middleware 做同样的两件事；官方 SDK 的工厂函数拿得到 `*http.Request`，按请求构造 server 更直接。
- SDK 行为（`github.com/modelcontextprotocol/go-sdk` v1.8.0，按源码核对）：
  - 无状态模式要求请求头 `Content-Type: application/json`，`Accept` 同时包含 `application/json` 和 `text/event-stream`，缺一个返回 400 或 415。curl 测试要带齐。
  - 2026-07-28 之前协议版本的客户端每个 POST 拿到一个用默认初始化参数合成的临时会话，`initialize`、`tools/list`、`tools/call` 各发各的也能工作。
  - `PropagateRequestCancellation` 只对 2026-07-28 及以后协议版本的请求生效。旧版本客户端取消调用时发的 `notifications/cancelled` 落在另一个 POST 的临时会话里，到不了正在执行的 handler，这类调用靠 gRPC deadline（10s）兜底结束。
  - 默认开启 DNS rebinding 防护：经 127.0.0.1 到达、`Host` 却不是 localhost 的请求返回 403。自部署形态用 `localhost:8080` 访问即可；经 tailnet 域名访问时网关监听在 tailnet 地址上，不触发这条规则。
- 工具分两类实现：
  - **知识库工具**：见第 6.4 节，经 gRPC 调用 kb 服务。
  - **HTTP 工具**：按配置里的请求模板调用第三方 API，结果原样作为工具输出。路径参数按单个路径段转义，拒绝 `.`、`..` 及其编码变体，防止通过参数改写目标路径（higress `mcp-server` 插件的 REST-to-MCP 有同样的处理）。

### 6.3 知识库服务：边界与通信 [v1.0]

知识库是独立的 Python 服务，使用 `grpc.aio` 接收网关调用，使用 `psycopg` 访问自己的 `kb` schema。两个服务使用独立的连接串，Compose 中连接同一个 ParadeDB 实例。调用有两个方向。

| 方向 | 协议 | 用途 | 认证 |
| --- | --- | --- | --- |
| 网关 → 知识库 | gRPC，只监听内网 | 检索、精确匹配、读取、列目录、上传、查任务、删除、更新标签 | metadata `authorization` 带 `Bearer <内部服务令牌>`，由服务端拦截器校验；`x-delegation` 带委托令牌（第 5.3 节） |
| 知识库 → 网关 | HTTP `/v1`，和外部客户端相同 | embedding、rerank | `svc:kb` 的 API Key + `X-On-Behalf-Of` 委托令牌（v1.0 为内部服务令牌 + `X-Parent-Request-Id`，见第 5.3 节） |

知识库回调网关走公开的 `/v1` 接口，对网关来说它就是一个普通的消费者。所以知识库的每次子调用都自动经过准入、账本和结算，网关里不需要为它另写一条内部计费路径。

[Knowledge gRPC 契约](../proto/knowledge/v1/knowledge.proto) 生成 Go 与 Python 绑定。上传首帧携带文档路径、类型线索、标签与父请求 ID，后续帧传原文件字节。知识库将文件与任务持久化后返回 `job_id`。此后的入库由后台 worker 执行，回调使用该任务的父请求 ID 和独立的 HTTP 超时。

| 消息 | 字段与语义 |
| --- | --- |
| `SearchRequest` | `query` 是查询正文，`scope` 与 `tags` 按第 6.6 节过滤，`top_k` 缺省为 8，显式值为 1–20。网关将已持久化的工具请求 ID 写入 `parent_request_id`，知识库查询 embedding 时将它作为 `X-Parent-Request-Id` 传回网关。 |
| `SearchResponse` | `results` 是按排名返回的装载段落。v1.0 使用 RRF 排名，`reranked` 为 `false`。 |
| `SearchResult` | `chunk` 复用 `DocumentChunk` 表示整段。其 `uri` 为文档的 `kb://<path>`，`heading_path` 和 `text` 分别是标题路径与段正文，`page_start`、`page_end` 是覆盖块的 PDF 页码范围（从 1 开始，含两端，无页码时省略）。`chunk_start`、`chunk_end` 是段覆盖的首尾块序号（从 0 开始，含两端）。`hit_chunk` 是段内得分最高的命中块序号，`score` 是该命中的分数。分数相同时取检索排名靠前的命中。该命中块正文因预算被截短时，`truncated` 为 `true`。`version_seq` 是段落所读的文档版本序号。 |
| `GrepRequest` | `pattern` 按字面匹配，`regex=true` 时按简单正则匹配。`scope` 与 Search 使用同一语义。匹配在知识库内完成。 |
| `GrepResponse` / `GrepMatch` | `matches` 中每条包含文档 `uri`、命中块序号 `hit_chunk`、命中行 `line` 与所读版本 `version_seq`，最多 50 条。 |
| `ReadRequest` / `ReadResponse` | 请求的 `uri` 无片段，`from_chunk` 为起始块序号，`max_chars` 为字符预算；可选 `version_seq` 指定续读的版本，它已不是生效版本时返回 `FAILED_PRECONDITION`。响应返回连续整块、`next_chunk` 与所读的 `version_seq`。 |

Search 和 Grep 的 RPC `uri` 均为无片段的文档 URI。网关用零基 `hit_chunk` 拼出模型引用 `kb://<path>#chunk-N`。引用按读取时的生效版本解析；Search、Grep、Read 都返回所读的 `version_seq`，续读时带上它，文档在两次读取之间发布了新版本时，调用方得到明确错误并从头读取，而不会把两个版本的块拼在一起。

检索类调用沿用网关传入的 gRPC 时限。知识库把 `context.time_remaining()` 换算为单个单调时钟 deadline，用它约束 HTTP 回调、退避和数据库查询。网关取消检索时，gRPC 取消知识库协程，HTTP 连接关闭后网关取消在途上游调用。

知识库的 gRPC Health Check 使用同一内部服务令牌，能够访问已迁移的知识库时返回 `SERVING`。服务地址和配置见 [README](../README.md#运行)。

网关为检索类调用设置 deadline（默认 15s）。工具 handler 的 `context` 何时会因客户端断开而取消，取决于 MCP 协议版本，见第 6.2 节。

### 6.4 工具设计 [v1.0]

工具是给 Agent 用的接口，按 Agent 的使用方式设计：

- 描述里写清楚什么时候用、什么时候换另一个工具。
- 返回给模型的是紧凑文本，搜索段落与精确匹配行带块引用。MCP 的 `structuredContent` 提供同一结果的结构化数据，供评测程序读取。
- 返回量有上限，超出时告诉模型怎么取后续内容。
- 出错时返回工具错误，错误信息说明下一步怎么做（例如“scope 超出可读范围，可读前缀为 runbooks/、k8s/”）。

| 工具 | 参数 | 返回 | 适用场景 |
| --- | --- | --- | --- |
| `search_knowledge` | `query`，可选 `scope`、`tags`、`top_k`（默认 8，上限 20） | 装载后的段落及命中块引用、分数与截断状态 | 语义问题的首选入口 |
| `grep_knowledge` | `pattern`，可选 `scope`、`regex`（默认 `false`） | 命中行及块引用，最多 50 条 | 错误码、命令名、配置项、指标名等精确标识 |
| `read_document` | `uri`（可带 `#chunk-N`），可选 `from_chunk`、`max_chars`（默认 4000）、`version_seq` | 从指定块开始的连续整块及 `next_chunk` | 展开命中块或继续阅读文档 |
| `list_knowledge` | 可选 `prefix`、`tags` | 子目录和文档：路径、标题、标签、更新时间、块数 | 浏览目录，确定后续检索的 `scope` |
| `save_knowledge` | `path`、`content`（Markdown），可选 `tags` | `job_id`；入库完成后即可被检索 | Agent 记录结论、整理笔记；同路径写入生成新版本 |

`read_document` 在 MCP 层拆分 URI。显式 `from_chunk` 优先（包括 0），其次用片段里的非负十进制块序号，二者都省略时从第 0 块开始。非法片段返回工具参数错误。Read RPC 接收无片段的 `uri` 和起始块序号，路径含 `#` 时返回参数错误。Read 首块始终整块返回，即使超过 `max_chars`。Search 标记截断时，用 `read_document(uri, from_chunk=hit_chunk)` 重读命中整块。`next_chunk` 指向下一待返回的整块，读完时为 `null`。续读时传入上一次返回的 `version_seq`；文档已发布新版本时工具返回错误，提示从第 0 块重新读取。

以下各工具依次给出 `content` 中的文本和 `structuredContent` 中的 JSON。JSON 使用 proto 的字段名，空列表返回 `[]`，缺省的页码与版本序号返回 `null`。

**`search_knowledge`**

```text
kb://runbooks/redis/high-memory.md#chunk-3  （Redis > 内存告警）  0.01639344
先执行 redis-cli INFO memory。
命中块已截断。用 read_document("kb://runbooks/redis/high-memory.md#chunk-3") 读取整块。
```

```json
{
  "results": [{
    "chunk": {
      "uri": "kb://runbooks/redis/high-memory.md",
      "heading_path": "Redis > 内存告警",
      "text": "先执行 redis-cli INFO memory。",
      "page_start": null,
      "page_end": null
    },
    "score": 0.01639344,
    "hit_chunk": 3,
    "chunk_start": 3,
    "chunk_end": 3,
    "truncated": true,
    "version_seq": 2
  }],
  "reranked": false
}
```

**`grep_knowledge`**

```text
kb://runbooks/redis/high-memory.md#chunk-3  先执行 redis-cli INFO memory。
```

```json
{
  "matches": [{
    "uri": "kb://runbooks/redis/high-memory.md",
    "hit_chunk": 3,
    "line": "先执行 redis-cli INFO memory。",
    "version_seq": 2
  }]
}
```

**`read_document`**

```text
kb://runbooks/redis/high-memory.md#chunk-3  （Redis > 内存告警）
先执行 redis-cli INFO memory。
检查 used_memory 与 maxmemory。

继续阅读时用 read_document("kb://runbooks/redis/high-memory.md", from_chunk=4, version_seq=2)。
```

```json
{
  "chunks": [{
    "uri": "kb://runbooks/redis/high-memory.md",
    "heading_path": "Redis > 内存告警",
    "text": "先执行 redis-cli INFO memory。\n检查 used_memory 与 maxmemory。",
    "page_start": null,
    "page_end": null
  }],
  "next_chunk": 4,
  "version_seq": 2
}
```

**`list_knowledge`**（`prefix="runbooks/redis/"`）

```text
runbooks/redis/examples/
runbooks/redis/high-memory.md  （high-memory，redis，5 块）
```

```json
{
  "directories": ["runbooks/redis/examples/"],
  "documents": [{
    "path": "runbooks/redis/high-memory.md",
    "title": "high-memory",
    "tags": ["redis"],
    "updated_at": "2026-11-20T08:00:00Z",
    "chunk_count": 5,
    "active_version_status": "ready",
    "active_version_seq": 2,
    "latest_job_state": "done",
    "latest_version_seq": 2,
    "active_scanned_page_count": null
  }]
}
```

`updated_at` 用 UTC RFC 3339 字符串，`latest_job_state` 沿用文档管理接口的 `pending`、`running`、`done`、`failed`、`unknown`。`active_scanned_page_count` 在生效版本无扫描页统计时为 `null`。

**`save_knowledge`**

```text
已提交入库任务 7c36b8d5-48fa-4982-948c-da92153d0028。入库完成后可检索。
```

```json
{"job_id": "7c36b8d5-48fa-4982-948c-da92153d0028"}
```

每次工具调用按单次价格计费；它内部发起的 embedding、rerank 子调用通过委托令牌单独计费，在请求详情里显示为子请求。

### 6.5 入库 [v1.0]

网关记录上传请求，把上传者和父请求 ID 一并发送给知识库。v1.2 起，网关要求上传路径落在写授权内，并签发 24 小时入库令牌。知识库落盘并提交入库任务后，网关可以携带 `job_id` 返回 202。

```text
控制面板上传 / POST /api/kb/documents / MCP save_knowledge ──▶ 网关：记录 requests(kind=ingest)
  网关 ──CreateDocument（client-streaming）──▶ 知识库：原文件落盘；同一事务插入 pending 版本与任务
  ◀── job_id ── 网关返回 202
入库 worker（知识库进程内）：领取任务 → 解析 → 切块 → 批量 embedding（回调网关）→ 发布版本
```

1. **上传与版本分配**。原文件以流计算 SHA-256，临时文件同步后原子改名，以摘要作为存储卷内的文件名。文档、版本和任务使用 UUIDv4。上传事务持有文档行锁，在同一路径下串行递增版本序号，并同时建立 `pending` 版本与任务。重新上传软删路径时恢复原文档并分配新版本。文件和上传入口见 [原文件存储](../kb/kb_service/blobs.py) 与 [文档 RPC](../kb/kb_service/documents.py)。
2. **领取与重试**。进程内有两个 worker，通过 `FOR UPDATE SKIP LOCKED` 领取任务。租期两分钟，每 30 秒续期。每次领取增加尝试次数，续期和写入要求次数匹配且租约有效。失去租约的任务由其他 worker 重新领取，可重试故障最多尝试三次，重试间隔从一秒起按指数增长。任务执行可重复，发布权由有效租约约束。见 [任务状态](../kb/kb_service/jobs.py) 与 [worker](../kb/kb_service/worker.py)。
3. **去重**。新版本的 SHA-256 与解析类型都与当前生效版本相同时（同样的字节换一种解析器会得到不同正文，需要重新处理），任务直接 `done`，版本记为 `skipped`，读取继续使用现有版本和向量。并发任务可能同时开始计算，发布时会在文档行锁下再次比较摘要与解析类型。
4. **解析**。按文件类型选择 [解析器](../kb/kb_service/parsers.py)，输出统一文档格式。正文为 Markdown，PDF 另带按正文排序、互不重叠的半开字符区间及原文件页码。UTF-8 Markdown 和纯文本保留原文。HTML 剥离脚本、样式等不可见节点，再转换为 Markdown。PDF 用 pymupdf4llm 的规则模式逐页生成 Markdown，跳过没有可提取文字的页。此类页计入版本的扫描页数，`List` 返回生效版本的计数，`GetJob` 返回该任务对应版本的计数。全扫描文档以“扫描件需要 OCR，当前不支持”失败。解析和切块在同一个独立子进程中执行，沿用上传大小上限，Linux 用 [解析内存设置](../kb/kb_service/config.py) 限制子进程的地址空间。硬超时默认 120 秒（`KB_PARSE_TIMEOUT_SECONDS`；约 600 页的文字层书籍实测约 20 秒），超时后杀死并回收进程。标题路径取标题的纯文本，去掉粗体等行内标记。子进程回传切好的块与版本扫描页数，主进程限制回传字节数。超时、异常退出、解析错误或回传超限均使任务失败。
5. **切块**。按顶层 Markdown 标题建立层级路径，同一标题段内约 500 个近似 token 一块，普通文本相邻块重叠至多约 50 个。汉字、假名、韩文、标点与其他独立符号逐字计数，其余词字符每连续至多 12 字符计一个，空白跳过。表格与代码块按原文整块保留，超长块可以超过切块目标。按源区间推导页码，详见 [切块](../kb/kb_service/chunks.py)。
6. **向量与索引**。向量输入由文档标题、标题路径和块正文组成。每批至多 64 块且 JSON 请求不超过 2 MiB。单块超出请求限制时任务失败。回调网关使用内部服务令牌和上传的父请求 ID。429 每批最多就地重试两次，等待按 `Retry-After`，缺省按指数退避。需等待超过 30 秒或就地次数耗尽时交给任务重试，仍保留等待提示，提示最多计一天。响应须提供 1024 维向量与实际模型名，版本用该模型名与查询向量保持一致。写块时 ParadeDB 使用 jieba 维护 BM25 索引。见 [embedding 回调](../kb/kb_service/embeddings.py)。
7. **发布**。写入块、版本标为 `ready`、切换生效指针与任务标为 `done` 在同一事务完成。文档记录发布序号 `published_seq`：版本序号高于它时才更新指针并推进该序号，按重复跳过的版本同样推进它。因此旧任务晚完成也只能供后续清理，最新一次上传的内容始终可见。终止失败时任务和版本同一事务标为 `failed`，查询继续读此前的生效版本。软删由文档状态控制可见性，发布在文档行锁下更新版本和指针。软删文档在保留期内可以通过重新上传恢复，版本切换与软删后的数据回收由定时任务执行。

单实例知识库在开始接收上传前回收存储目录里遗留的暂存文件。原文件的摘要命名将它们与暂存文件区分开。

**延后清理**。知识库进程启动时执行首轮清理，之后按配置的间隔继续。清理分批提交，失败会记录日志，后续轮次继续处理。

- 清理保留可见文档的生效版本，以及任何状态为 `pending` 或 `indexing`、或有待执行或运行中任务的版本。软删文档的全部版本至少保留到软删时间加保留期。可见文档的非生效版本从创建或完成发布的较晚时间起保留，曾可能生效的版本还保留至当前生效版本的发布时间加保留期。现有版本记录保存发布时间，因此用当前生效版本的发布时间作为旧版本退出生效的保守界限。
- 清理与发布、恢复上传串行使用同一文档行锁。清理跳过已锁定的文档，锁定后重新检查指针和任务状态，再在同一事务内删除过期版本的块并清空其 `blob_path`。过期软删文档的指针若指向本批被清理的版本，也在该事务内清除。文档、版本和任务记录保留用于追溯，原路径重传仍分配递增版本序号。清除指针后，同内容重新上传会重新入库。
- 原文件以 SHA-256 命名。上传在收完临时文件后取得按摘要派生的 PostgreSQL 事务级 advisory lock，持锁改名并提交版本与任务。清理取得同一把锁后，用新的数据库快照确认所有版本都已释放该文件引用，再删除文件。共享同一摘要的版本只在最后一个引用释放后回收原文件。数据库提交与文件删除之间发生故障时，下轮从存储卷重新发现孤立文件。见 [清理任务](../kb/kb_service/cleanup.py)。

入库是交给 worker 执行的任务，需要租约、重试和单一发布者，所以用知识库自己库里的任务表。网关侧的用量和权益是已经发生的事实，需要被多个订阅方消费，v1.4 起走 Kafka。两者各用各的机制。

检索时查询向量必须由版本记录的同一模型计算。更换 embedding 模型等于对所有文档创建新版本。

`Read` 用 `kb://<path>` 读取生效版本的连续块，到达字符预算或响应大小预算时返回下一块序号。第一块整体返回，以便读完超出字符预算的表格和代码块。`List` 展示前缀下的直接子目录和文档，分别报告生效版本与最新任务，便于显示更新中的状态。参见 [文档 RPC](../kb/kb_service/documents.py)。

### 6.6 检索与装载 [v1.0；重排 v1.1]

`Search` 的处理流程见 [检索实现](../kb/kb_service/retrieval.py)。

1. **范围**。Search 和 Grep 在召回前应用 `scope`，省略时使用整个可读范围。以 `/` 结尾时按字面目录前缀匹配，例如 `runbooks/redis/` 包含子目录中的文档。其他值按完整相对路径精确匹配。目录前缀与路径中的 `%`、`_` 都是普通字符。Search 的 `tags` 与 List 一致，空列表放行所有标签，非空列表命中任一标签即可（`tags && ...`）。路径与标签同时满足才纳入候选。可读范围在 v1.0 为整个项目，v1.2 起由令牌里的 `rp`、`rt` 限定。
2. **查询向量**。经网关调用 `embed-default`，使用服务令牌与 `X-Parent-Request-Id`。HTTP 429 沿用 [入库的等待规则](../kb/kb_service/embeddings.py)，最多重试两次。重试耗尽返回可重试的 `RESOURCE_EXHAUSTED`，整体时限耗尽返回 `DEADLINE_EXCEEDED`，客户端取消时结束等待或在途调用。
3. **两路召回**。获取查询向量后开启只读 `REPEATABLE READ` 事务。关键词召回、向量召回和装载共用同一快照，发布切换时一次检索只看到其中一个生效版本。
   - **关键词**。按 `pdb.jieba` 分词，保留含字母或数字的词。词数组为空时跳过。使用绑定的词数组做全词匹配，限定项目、未软删文档、生效版本、路径和标签后取 BM25 前 50。
   - **向量**。在同样的范围内，额外限定版本的 `embedding_model` 等于查询回调返回的实际模型名，按余弦距离取前 50。规划器可选择范围内精确排序或 HNSW 迭代扫描。HNSW 召回可能少于 50，赋名次前按实际距离重排，并以块 ID 打破距离并列。
4. **融合**。按块 ID 合并两路排名，用 RRF（k = 60）计分，并列时按块 ID 排序，取前 30。v1.0 从中取前 `top_k`，默认 8、上限 20，`reranked` 为 `false`。
5. **重排**（v1.1）。经网关调用 `rerank-default`，取前 `top_k`。失败或超时时沿用 RRF 顺序，`reranked` 为 `false`。
6. **装载**。按分数先分配命中块正文，再加入同版本、同标题路径的前后各一块。相邻块合并为一段，共享的源文本保留一次。每段引用得分最高的命中块，并保留覆盖范围。总字符预算由 [`KB_SEARCH_MAX_CHARS`](../kb/kb_service/config.py) 控制，默认 6000。预算不足时舍弃低分命中，最高分命中自身超出总预算时截短并设置 `truncated`。

`Grep` 按路径读取可见版本，按块序拼接每块新增的正文。字面模式对重建的正文先做大小写不敏感的整篇预筛，通过后再逐行匹配。正则模式直接对原文行执行 PostgreSQL 正则，锚点对应原文行边界。两个模式均为每行保留首次匹配，引用指向匹配起点所在块。重建时按版本 ID 取块，整篇预筛覆盖跨块的字面匹配。SQL 绑定模式参数，事务内的 `statement_timeout` 取剩余时限以内的值。非法表达式映射为 `INVALID_ARGUMENT`，超时映射为 `DEADLINE_EXCEEDED`。按路径、行序返回前 50 条。超长行返回最多 1000 个字符，片段包含首个命中。正则命中本身超过 1000 字符时返回该命中的前 1000 字符。`Read` 按 `ord` 顺序读取连续的块。

### 6.7 控制面板 [v1.0 起逐版扩展]

控制面板是一个 React + TypeScript 单页应用，用 Vite 构建，源码在 `web/`。构建产物输出到 `internal/ui/dist`，经 `go:embed` 打进网关二进制，挂在 `/ui`：存在的静态文件按路径返回，其余 `/ui/*` 路径返回 `index.html`，交给前端路由处理。部署时仍然只有一个网关镜像，Node 只在构建阶段使用。new-api（`web/` + `go:embed`）和 1Panel（Vite 输出到 Go 包目录再嵌入）用的是同一种交付方式。

请求记录、详情与能力页使用普通链接导航，服务端回落到入口文档；过滤与分页状态保存在 URL 中。当前页面使用原生表单、表格与 React 状态，不引入组件库、客户端路由库或数据请求库。fetch 配合 AbortController 负责请求和取消，页面交互规模适合直接维护。未构建前端时，嵌入目录保留占位文件，Go 可编译；`/ui` 返回 503 与构建提示。构建配置与输出位置见 [Vite 配置](../web/vite.config.ts)，静态文件处理见 [internal/ui](../internal/ui/ui.go)。

面板是网关 JSON 接口的一个调用方，和 pi、脚本、评测程序使用同一套接口（第 10 节）。后续版本加页面时，后端只新增接口，界面的渲染全部在浏览器里完成。

- **接口调用**：集中在 `web/src/api/`，请求和响应的类型在这里定义一次，页面只调用这一层。
- **开发**：`npm run dev` 起 Vite 开发服务器，把 `/api`、`/admin`、`/v1` 代理到本机网关；改前端时不需要重新编译网关。
- **认证**：v1.0 配置了门锁令牌时，面板首次打开要求输入令牌，保存在浏览器本地，之后每个请求带 `Authorization: Bearer <token>`。v1.2 起改为用 admin token 登录。
- **依赖**：npm + `package-lock.json` 锁定版本，CI 用 `npm ci` 安装。只引入页面确实用到的库；当前页面沿用 React 与浏览器 API。

| 版本 | 页面 |
| --- | --- |
| v1.0 | 0.1.0 提供请求列表、详情和能力页；0.3.0 请求详情按顺序展示多次尝试。0.4.0 文档页提供目录树、批量上传、标签编辑、任务状态、删除与切块预览 |
| v1.1 | trace 视图：一次 Agent 任务下的全部模型调用、工具调用和子调用 |
| v1.2 | 项目、用户、API Key；文档授权（按路径前缀或标签授予读写）；能力与上游配置改为在页面编辑，保存后热加载 |
| v1.3 | 钱包与充值；用量 |
| v1.4 | 对账与死信 |

0.3.0 的 [请求详情页](../web/src/pages/RequestDetail.tsx) 按接口返回的顺序呈现全部尝试，单独显示入口协议和每次尝试的上游协议。

[文档页](../web/src/pages/Documents.tsx) 展开目录时加载直接子项。文件选择器和拖放共用上传表单，每个文件提交一次，完整路径可用于给既有文档上传新版本。页面轮询本次上传的任务，并刷新含待处理文档的目录。表格分别展示生效版本与最新任务。切块预览逐页读取生效正文，显示标题路径和可用页码。修改标签只更新 `kb.documents.tags`，与向量计算独立。

## 7. 数据模型

构造候选上游正文失败时返回 400，请求终态为 `rejected`；账本仍保留先前实际尝试。全部候选因容量满被跳过时返回 429，attempt 列表为空。请求层映射由 [Outcome.RequestStatus](../internal/call/call.go) 负责，Attempt.Terminal 维护传输结果词汇。入口解析或路由失败在创建账本前返回。

requests.protocol_in 记录客户端入口协议，attempts.protocol_out 记录该次尝试的上游协议；同协议路径二者相同，跨协议路径二者不同。字段由 [账本写入](../internal/ledger/ledger.go) 维护，面板通过 [请求详情接口](../internal/admin/admin.go) 读取。

一个 PostgreSQL 实例，`gw` schema 归网关和 worker 写。迁移用纯 SQL，执行方式和改表规则见第 7.2 节。

各表的引入版本：v1.0 有 `projects`、`consumers`（只有默认行和 `svc:kb`）、`requests`、`attempts`，以及全部 `kb` 表；v1.2 加 `plans`、`api_keys`、`kb_grants`；v1.3 加 `wallets`、`wallet_entries`；v1.4 加 `outbox`、`usage_daily`、`processed_events`。归属列（`project_id`、`consumer_id`）从 v1.0 起就在，加身份时不需要改表。

基础表 `projects`、`consumers` 与默认行定义见 [初始化迁移](../migrations/00001_init.sql)。`plan_id` 在 v1.0 为可空文本；v1.2 创建 `plans` 后追加迁移建立外键与必填约束。

请求与尝试表见 [请求迁移](../migrations/00002_requests.sql)。0.1.0 引入全部列；parent_request_id 为可空的知识库子调用归属预留（0.4.0）；caller_id 从 0.1.0 起必填，当前写默认用户，v1.2 委托调用支持与计费归属不同的调用者，reserved_amount、cost 为 v1.3 结算预留，分别默认零和空。trace_id 从 X-Trace-Id 读取。consumer_id/trace_id 与 started_at 索引支持过滤，started_at 与 id 支持稳定分页，running 部分索引支持清扫。

requests.status 使用 running | ok | rejected | upstream_failed | broken_after_output | client_canceled | abandoned；attempts.outcome 使用 ok | retryable_error | fatal_error | timeout | broken_after_output | canceled。RequestStatus 与 AttemptOutcome 在 call 包定义类型化常量，供账本与查询复用；有尝试时由 call.Attempt.Terminal 映射传输结果，原因码写 attempts.error。首次尝试前结束时，客户端取消记 client_canceled，请求时限到期或停机取消记 upstream_failed，账本更新请求终态和耗时。整体请求 deadline 到期使用 request_timeout，流中空闲超时使用 upstream_idle_timeout；输出前整体请求 deadline 映射 upstream_failed/timeout，空闲超时映射 upstream_failed/retryable_error；输出后均映射 broken_after_output。首个有效内容时间（FirstOutputAt）存在即视为已输出，成功 HTTP 响应在此后中断记 broken_after_output；客户端取消记 client_canceled/canceled。路由成功的请求先插入 running，返回后在同一事务插入 attempts 并更新请求，结束写入使用独立五秒 context，写入失败记录 request_id。清扫仅更新过期 running，后续正常结束可补齐终态与用量。

以下为后续版本的数据模型：

```sql
CREATE TABLE gw.plans (
  id                 text PRIMARY KEY,
  project_id         text NOT NULL REFERENCES gw.projects(id),
  name               text NOT NULL,
  capabilities       jsonb NOT NULL,          -- {"chat-default":{"max_concurrency":4}, "web_search":{"max_concurrency":2}}
  max_concurrency    int NOT NULL,            -- 消费者整体并发上限
  tpm                int,                     -- 每分钟 token 上限，空为不限
  enforce_balance    bool NOT NULL DEFAULT true,
  version            bigint NOT NULL DEFAULT 1
);

CREATE TABLE gw.api_keys (
  id                 text PRIMARY KEY,
  consumer_id        text NOT NULL REFERENCES gw.consumers(id),
  key_hash           bytea NOT NULL UNIQUE,   -- sha256(明文)，明文只在签发时返回一次
  key_prefix         text NOT NULL,
  revoked_at         timestamptz,
  created_at         timestamptz NOT NULL DEFAULT now()
);

-- 文档授权：管理员按路径前缀或标签给用户授予读写权限
CREATE TABLE gw.kb_grants (
  id                 bigserial PRIMARY KEY,
  project_id         text NOT NULL REFERENCES gw.projects(id),
  consumer_id        text NOT NULL REFERENCES gw.consumers(id),
  mode               text NOT NULL,           -- read | write
  prefix             text,                    -- 'runbooks/redis/'
  tag                text,                    -- 'team-sre'，只用于读授权
  CHECK (prefix IS NOT NULL OR tag IS NOT NULL)
);

CREATE TABLE gw.wallets (
  consumer_id        text PRIMARY KEY REFERENCES gw.consumers(id),
  balance            bigint NOT NULL,         -- 微单位
  version            bigint NOT NULL DEFAULT 0,
  updated_at         timestamptz NOT NULL DEFAULT now()
);

-- 钱包流水：充值和扣费。扣费行的 request_id 唯一，是结算的幂等键
CREATE TABLE gw.wallet_entries (
  id                 bigserial PRIMARY KEY,
  consumer_id        text NOT NULL REFERENCES gw.consumers(id),
  kind               text NOT NULL,           -- topup | charge | adjust
  amount             bigint NOT NULL,         -- 充值为正，扣费为负
  request_id         text UNIQUE,
  created_at         timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE gw.outbox (
  id                 bigserial PRIMARY KEY,
  topic              text NOT NULL,
  key                text NOT NULL,           -- Kafka 分区键
  payload            jsonb NOT NULL,
  created_at         timestamptz NOT NULL DEFAULT now(),
  published_at       timestamptz
);
CREATE INDEX ON gw.outbox (id) WHERE published_at IS NULL;

CREATE TABLE gw.usage_daily (
  consumer_id        text NOT NULL,
  day                date NOT NULL,
  capability         text NOT NULL,
  calls              bigint NOT NULL DEFAULT 0,
  input_tokens       bigint NOT NULL DEFAULT 0,
  output_tokens      bigint NOT NULL DEFAULT 0,
  cost               bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (consumer_id, day, capability)
);

-- 非幂等消费者的去重表（rollup 的累加不幂等）
CREATE TABLE gw.processed_events (
  consumer_group     text NOT NULL,
  event_id           text NOT NULL,
  processed_at       timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer_group, event_id)
);
```

账本只记元数据、token 数和金额，不存提示词、回答和工具参数。

v1.4 完整结算流程的写入时机：

- 通过准入后插入 `requests(running)`。
- 每次尝试结束插入一行 `attempts`。
- 请求结束时在一个事务里更新 `requests` 终态并插入 `usage.v1` outbox 事件。
- 被准入拒绝的请求也插入一行 `requests(rejected)`，不产生用量事件。

清扫任务（worker）：开始时间早于“最长请求时长 + 租约 TTL”的 `running` 行，在一个事务里标为 `abandoned`、`cost` 取预留额、插入用量事件。崩溃实例留下的预留因此也会被结算，Redis 里的挂起项随之删除。

### 7.1 `kb` schema

[知识库初始化迁移](../kb/migrations/00001_init.sql) 定义文档、版本、文本块、入库任务和索引。

- `documents` 以项目与路径标识文档。检索只看 `active_version_id` 指向的版本，并排除已软删除的文档。
- `document_versions` 记录原文件位置、内容摘要和计算向量所用的模型。每个文档按版本序号递增。
- `chunks` 按 `ord` 记录块序号。`heading_path` 保留标题路径，可空的 `page_start`、`page_end` 保留 PDF 页码。[块重叠长度](../kb/migrations/00004_chunk_overlap.sql) 记录每块开头与前一块共享的字符数，用于合并正文与还原原文行。正文使用 jieba 分词的 BM25 索引，向量使用余弦距离的 HNSW 索引，维度随 `embed-default` 模型确定（bge-m3 为 1024）。
- 0.4 旧服务写入的块重叠长度为 NULL。知识库后台维护在服务启动后的首轮及随后每个清理间隔检查生效版本中的旧块。它逐个锁定文档，核对保留原件的 SHA-256，用隔离解析器重新切块，并逐块比对序号、标题路径、正文、页码及已有的重叠长度。全部一致才在同一事务填充该版本的空值。该文档的发布、软删除和清理等修改等待文档锁。并发恢复在拿锁后重读数据，跳过已填充的版本。原件缺失、解析失败或块不一致时，该版本保留原值，记录失败并在下一轮维护重试。回滚期间旧服务新增的块走同一恢复流程。
- Search 装载到缺少重叠长度的块，或 Grep 读取到含此类块的版本时，返回 `UNAVAILABLE`。查询使用同一个只读快照，维护提交后发起的查询可读取新写入的长度。Read 仍可读取原始块。
- `ingest_jobs.state` 是任务状态的唯一来源。任务以 `parent_request_id` 关联上传请求，回调产生的子请求也使用这个关联。领取次数同时标识当前尝试，`source_type` 保留版本的解析器选择。参见 [入库迁移](../kb/migrations/00002_ingest_source_type.sql)。

### 7.2 迁移与表结构演进 [v1.0]

[Compose](../deploy/docker-compose.yml) 的一次性迁移容器与本地 `mise run db:migrate` 共用 [迁移脚本](../deploy/migrate.sh)。脚本依次执行网关和知识库的 SQL 迁移，各自使用独立的连接串和版本表。知识库迁移在 ParadeDB 上启用 `pg_search`、`vector` 和 `pg_trgm`。

0.3.0 的 pgvector 卷由旧镜像打开并导出。0.4.0 从 ParadeDB 初始化的新卷起步，获得扩展与该镜像对应的排序规则。逻辑恢复保留网关数据与迁移版本表，迁移接着执行剩余网关变更和知识库变更。操作步骤见 [0.3.0 升级指南](../README.md#从-030-升级到-040)。

- **文件**：按递增编号命名，例如 `00001_init.sql`，文件里用 `-- +goose Up` 标出要执行的语句。只写 Up；撤销一次改动也写成一个新的迁移。
- **执行入口**：`gateway` 与 `kb` 等两套迁移成功后才启动，服务进程启动时只使用已迁移的表。集成测试在临时 ParadeDB 实例上执行对应的迁移。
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

## 8. Redis [v1.3]

Redis 存跨实例共享、会过期、可从 PG 重建的派生状态；PG 存事实。任何分歧以 PG 为准修正。

### 8.1 键

```text
lease:c:{cid}        ZSET   member=lease_id  score=到期时间(ms)       消费者并发租约
wal:{cid}            HASH   balance, version, pending,              钱包快照与挂起额
                            p:<request_id> → 金额
lease:up:{uid}       ZSET   member=lease_id  score=到期时间(ms)       上游账户并发租约
rl:{cid}             HASH   tokens, ts                              TPM 令牌桶
ent:{cid}            STRING 权益 JSON（带 version），TTL 10min ± 抖动
key:{sha256}         STRING 消费者 id，或 none（不存在），TTL 60s
```

`{cid}` 是 hash tag：同一消费者的租约和钱包落在同一个 slot，准入脚本可以同时操作两者，以后迁到 Redis Cluster 也成立。上游租约按另一个 slot 单独获取。

所有脚本用 `redis.call('TIME')` 取时间，多个网关实例的时钟偏差不影响租约到期判断。OpenViking 的 `openviking_gateway/lua/kernel_capture_*.lua` 同样以 Redis 服务端时间为准。

### 8.2 准入脚本（一次原子执行）

```text
输入：lease:c:{cid}、rl:{cid}、wal:{cid}；lease_id、并发上限、TTL、TPM、估算 token 数、request_id、预留额、是否强制余额
1. ZREMRANGEBYSCORE lease:c:{cid} -inf now
2. ZCARD >= 并发上限                       → 返回 consumer_concurrency
3. 令牌桶补充：tokens = min(TPM, tokens + (now - ts) × TPM / 60000)
   tokens < 估算 token 数                  → 返回 tpm_exceeded（附带需要等待的毫秒数）
4. 强制余额时：wal 缺少 balance 字段        → 返回 need_load
              balance - pending < 预留额   → 返回 insufficient_balance
5. ZADD lease:c:{cid} now+TTL lease_id
6. tokens -= 估算 token 数；写回 tokens、ts
7. HSET wal:{cid} p:<request_id> 预留额；HINCRBY wal:{cid} pending 预留额
```

所有检查都通过后才开始写，任何一步拒绝都不留下部分状态。

- 预留额 = 估算 token 数 × 价格。估算 token 数 = 请求体字节数 / 3 + `max_tokens`（未指定时取 4096）；工具取单次价格。
- `need_load`：Go 侧从 PG 读余额和未结算请求（`running` 的预留额，以及已结束但没有扣费流水的 `cost`），用加载脚本在 `balance` 缺失时一次性写入，然后重试准入。
- TPM 和余额是同一个模式：准入时按估算扣，结束时按实际补差。差值可以让令牌桶变成负数，下一次请求就要多等一会儿。
- 拒绝时返回 429（`consumer_concurrency`、`tpm_exceeded`，后者带 `Retry-After`）或 402（`insufficient_balance`），错误体用 OpenAI 错误格式。
- 委托子调用（第 5.3 节）的租约用服务身份的 `lease:c:{svc}`，令牌桶和钱包用 `sub` 的。两者不在同一个 hash slot，所以子调用的准入拆成两个脚本：先取服务租约，再做 TPM 和余额，后者失败时释放前者。

### 8.3 其余脚本

| 脚本 | 时机 | 动作 |
| --- | --- | --- |
| 上游租约获取 | 每次尝试前 | 清理过期成员，未满则 `ZADD`，满了返回 `upstream_capacity`，调用方换下一个候选 |
| 续期 | 流式请求期间每 TTL/3（10s） | `ZADD XX` 刷新两层租约的到期时间 |
| 释放 | 尝试结束 / 请求结束 | `ZREM` 自己的 `lease_id`，重复释放或错配的释放不会删掉别人的槽 |
| 结束 | 请求结束事务提交后 | `p:<request_id>` 改为实际金额，`pending` 加上差值；令牌桶按“实际 token 数 − 估算 token 数”补差 |
| 结算 | settler 的 PG 事务提交后 | 对批次里每个 `request_id`：存在则 `HDEL` 并从 `pending` 减去该字段的值；`version` 比现有新时写入 `balance` 和 `version` |

续期失败时（比如 Redis 重启后成员丢了），已经在流式输出的请求继续完成，只记一条告警日志；这段时间里实际并发可能短暂超过上限。

和秒杀扣库存的区别：库存是一次性扣减；并发槽是借出后必须归还的资源，归还方可能已经崩溃。用 `INCR/DECR` 计数时，崩溃实例没执行的 `DECR` 会永久占住一个槽，所以每个占用都带到期时间，由存活方续期，崩溃方的占用由时间回收。litellm 的 `parallel_request_limiter_v3.py` 用同样的“每个请求一个槽 id + TTL”登记表实现并发上限。

### 8.4 余额的正确性

可用额度 = PG 余额 − 在途预留 − 已结束但还没结算的金额。结算异步发生，PG 余额总是落后于实际消耗，`pending` 正好补上这段差：

| 时间点 | `balance` | `pending` 里这个请求的金额 |
| --- | --- | --- |
| 准入 | 不变 | 预留额 |
| 请求结束 | 不变 | 实际金额 |
| settler 提交后 | 已扣除 | 删除 |

结算脚本在一次执行里同时删除挂起项和刷新余额，所以不存在“已经从余额里扣了、挂起项还在”的重复计算，也不存在“挂起项删了、余额还没扣”的漏算。

对照两个现有实现：higress 的 `ai-quota` 插件在请求开始时只检查余额大于 0，结束后再 `DecrBy` 实际用量，并发请求可以无上界地透支；new-api 的 `BillingSession` 走预扣 → 结算补差 → 失败退款的完整生命周期，这里沿用这个生命周期，把扣余额从同步改成异步。

对账任务（worker，每分钟）以 PG 为准做两件事：删除 Redis 里已有扣费流水的 `p:<request_id>`；校验 `wallets.balance` 等于流水合计。

### 8.5 Redis 不可用

准入阶段访问 Redis 失败时返回 503，`error.code=admission_unavailable`。降级成进程内限流会让多实例下的上限按实例数放大，准入结果就不再可信。在途的流式请求不受影响，续期失败按上面的规则处理。

## 9. Outbox 与 Kafka [v1.4]

### 9.1 Topic

| Topic | 分区键 | 生产时机 | 消费者 |
| --- | --- | --- | --- |
| `usage.v1` | `consumer_id` | 请求结束事务、清扫事务 | `settler`、`rollup` |
| `entitlement.v1` | `consumer_id` 或 `plan_id` | 管理接口修改套餐、消费者、Key 的事务 | 每个网关实例（广播） |

`usage.v1` 的事件体：

```json
{
  "event_id": "req_01J...",
  "request_id": "req_01J...",
  "consumer_id": "c_01J...",
  "capability": "chat-default",
  "kind": "chat",
  "input_tokens": 1200,
  "output_tokens": 340,
  "usage_status": "reported",
  "cost": 5120,
  "finished_at": "2026-11-15T10:00:00Z"
}
```

### 9.2 为什么结算走异步

- **热路径只做追加写**：请求结束只更新自己的 `requests` 行并插入 outbox 行，各请求之间没有锁竞争。
- **钱包是热点行**：同一个消费者的并发请求如果同步扣费，都要更新同一行 `wallets`，在行锁上排队。按 `consumer_id` 分区后，同一个消费者的事件只在一个 settler 里串行处理，还能把一批事件合并成一次 `UPDATE`。
- **下游独立扩展**：日汇总、告警、对外 webhook 都是新的 consumer group，网关代码不变；新建一个 group 从头消费，就能重建 `usage_daily`。

两个参考项目面对同一个热点行问题：new-api 的 `model/utils.go` 在进程内存里按用户累加，每隔 N 秒批量写库，实例崩溃时丢失这段累加；litellm 的 `redis_update_buffer.py` 把增量先写进 Redis，再由抢到 `pod_lock_manager.py` 锁的那个实例批量提交到数据库。这里用 outbox 保证事件落盘，用 Kafka 分区保证同一消费者串行。

### 9.3 Relay

```sql
BEGIN;
SELECT id, topic, key, payload FROM gw.outbox
WHERE published_at IS NULL
ORDER BY id
LIMIT 200
FOR UPDATE SKIP LOCKED;
-- 批量发送到 Kafka（幂等 producer，acks=all），等待全部确认
UPDATE gw.outbox SET published_at = now() WHERE id = ANY(:ids);
COMMIT;
```

- 多个 worker 实例可以同时跑 relay，`SKIP LOCKED` 让它们各取不同的行。
- 发送成功、提交前崩溃：这批行回到未发布状态，下次再发一遍，消费者靠幂等吸收重复。
- 多个 relay 并行时，同一分区键的事件可能乱序到达。两个消费者都不依赖顺序：settler 做的是求和；权益事件带 `version`，消费方只认更大的版本。
- 空闲时每 200ms 轮询一次。已发布的行保留 7 天后由清理任务删除。

### 9.4 Settler

每次 poll 一批事件，按以下顺序处理：

```sql
BEGIN;
WITH ins AS (
  INSERT INTO gw.wallet_entries (consumer_id, kind, amount, request_id)
  SELECT consumer_id, 'charge', -cost, request_id FROM unnest(:consumer_ids, :costs, :request_ids)
       AS t(consumer_id, cost, request_id)
  ON CONFLICT (request_id) DO NOTHING
  RETURNING consumer_id, amount
)
UPDATE gw.wallets w
SET balance = w.balance + s.total, version = w.version + 1, updated_at = now()
FROM (SELECT consumer_id, sum(amount) AS total FROM ins GROUP BY consumer_id) s
WHERE w.consumer_id = s.consumer_id
RETURNING w.consumer_id, w.balance, w.version;
COMMIT;
```

1. 上面的事务：重复投递的事件在 `ON CONFLICT` 处被跳过，只有新插入的流水参与扣余额。
2. 对批次里涉及的每个消费者，读出当前 `balance` 和 `version`，执行结算脚本（第 8.3 节）。
3. 提交 Kafka offset。

| 崩溃点 | 恢复后 |
| --- | --- |
| PG 提交前 | 事件重投，正常处理 |
| PG 提交后、Redis 结算前 | 事件重投，流水全部冲突、余额不变；结算脚本照常执行，删除挂起项 |
| Redis 结算后、offset 提交前 | 事件重投，流水冲突；结算脚本里 `HDEL` 找不到字段，版本不更新，结果不变 |

**死信**：Kafka 分区内的消息按顺序处理，一条一直处理失败的消息会堵住它后面的所有消息。settler 把错误分成两类：

- **暂时性错误**（PG 或 Redis 连接失败、超时）：不提交 offset，指数退避后重试整批，等依赖恢复。
- **永久性错误**（payload 无法解析、消费者不存在、字段缺失）：同一条消息重试 3 次仍失败时，把原消息加上错误原因和原始 offset 写入 `usage.v1.dlq`，然后提交 offset，后面的消息继续处理。

`/admin/reconcile` 报告死信数量；修复数据后，可以用管理接口把死信重新投回 `usage.v1`，靠 `request_id` 幂等保证不会重复扣费。rollup 用同样的规则。

这一套和 RabbitMQ 的可靠性机制一一对应：幂等 producer + `acks=all` 对应 publisher confirm；处理完再提交 offset 对应手动 ack；DLQ topic 对应死信队列。

### 9.5 Rollup

累加不幂等，所以用去重表：

```sql
BEGIN;
INSERT INTO gw.processed_events (consumer_group, event_id) VALUES ('rollup', :event_id)
ON CONFLICT DO NOTHING;
-- 插入成功（影响 1 行）时才执行：
INSERT INTO gw.usage_daily (...) VALUES (...)
ON CONFLICT (consumer_id, day, capability) DO UPDATE
SET calls = usage_daily.calls + 1, input_tokens = ..., output_tokens = ..., cost = ...;
COMMIT;
```

### 9.6 为什么用 Kafka

在这个规模下 Redis Stream 也能承载事件量。选 Kafka 是为了三件事：日志按保留期落盘，新 consumer group 可以从头重放；多个独立 consumer group 各自维护 offset；按分区键保证同一消费者的事件只被一个 settler 处理。

Go 客户端用 `github.com/twmb/franz-go`，默认开启幂等 producer。

### 9.7 Kafka 不可用

网关不直接依赖 Kafka：请求照常完成，用量事件堆积在 outbox 表里。Kafka 恢复后 relay 按顺序补发，settler 补扣余额。堆积期间 Redis 的 `pending` 持续增长，准入按“余额 − pending”判断，所以不会因为结算延迟而透支。权益变更最晚在本地缓存 TTL 后生效。

## 10. 对外接口

### 10.1 `/v1`

0.1.0 提供模型发现与 Chat Completions；Responses 随 0.2.0、embeddings 随 0.4.0、rerank 随 v1.1 引入。

| 接口 | 行为 |
| --- | --- |
| `GET /v1/models` | 0.1.0 返回配置中的能力名；v1.2 起按套餐过滤 |
| `POST /v1/chat/completions` | Chat Completions 入口，`stream: true/false` |
| `POST /v1/responses` | [0.2.0] Responses 入口，`stream: true/false` |
| `POST /v1/embeddings` | [0.4.0] 非流式。按候选替换 `model`，其余请求字段与成功响应透传。账本记录 `kind=embedding`，输入用量取上游 `usage.prompt_tokens` |
| `POST /v1/rerank` | 请求体 `{model, query, documents, top_n}`，转发到上游的 rerank 接口 |

[共用入口流程](../internal/server/v1.go) 定义正文读取、路由和账本错误码。Chat 和 Responses 入口接收 `kind: chat`，embeddings 入口接收 `kind: embedding`。能力种类不匹配时返回 400 `capability_kind_mismatch`，消息包含实际和所需种类。服务调用的归属校验见 §5.3。[Chat 入口](../internal/server/chat.go) 与 [Responses 入口](../internal/server/responses.go) 分别定义解析错误码。入口与[候选交付](../internal/proxy/dispatch.go) 使用同一种 [JSON 错误体](../internal/protocol/error.go)。身份校验失败返回空正文 401。上游候选全部因容量满跳过时返回 429，`error.code=upstream_capacity`，使用共用 JSON 错误体。首次尝试前，请求时限到期返回 504（upstream_timeout），停机取消返回 503（gateway_shutdown），两者均使用共用 JSON 错误体。客户端自行断开时跳过响应写入。后续准入错误使用 OpenAI 错误格式，`error.code` 取值：`consumer_concurrency`、`tpm_exceeded`、`insufficient_balance`、`forbidden`、`invalid_delegation`、`admission_unavailable`。每个响应带 `X-Request-Id`，请求 ID 也存入 [request context](../internal/requestid/requestid.go)。

流中错误码由 [StreamErrorCode](../internal/protocol/failure.go) 定义：`upstream_stream_broken` 表示缺少终止帧或行/帧超限；`upstream_timeout` 表示空闲超时或整体 deadline；`upstream_error` 表示上游错误事件；`gateway_shutdown` 表示停机取消。message 带内部原因（如 broken_stream、upstream_idle_timeout、request_timeout、sse_line_too_large、sse_frame_too_large）或上游错误 message。

### 10.2 `/mcp`

见第 6.2 节。

### 10.3 知识库管理

0.4.0 的文档管理接口与 `/admin` 使用同一门锁认证。多用户的读写授权与上传者校验从 v1.2 起生效。

| 接口 | 权限（v1.2 起） | 行为 |
| --- | --- | --- |
| `GET /api/kb/documents` | 读授权内 | `prefix` 指定目录，根目录为空。可重复传 `tag`，匹配其中任一标签。返回 `directories` 和 `documents`，含直接子目录、文档元数据、生效版本与最新任务状态 |
| `POST /api/kb/documents` | `path` 在写授权内 | `multipart/form-data`，传一个 `path`、一个 `file`（上限 10 MiB）及零个或多个 `tags` 字段，每个字段一个标签。返回 202 与 `{"job_id":"…"}` |
| `GET /api/kb/jobs/{id}` | 上传者本人 | 返回 `job_id`、`state`、`version_seq` 和 `error` |
| `GET /api/kb/documents/{path}` | 读授权内 | 经 Read 分页读取生效版本的切块。可传无符号 `from_chunk`，默认从 0 开始。返回 `chunks`（含 `uri`、`heading_path`、`text`、可空的 `page_start`、`page_end`）和可空的 `next_chunk` |
| `PATCH /api/kb/documents/{path}` | 同上传 | 用 `{"tags":[…]}` 替换全部标签，空数组清空。返回 204 |
| `DELETE /api/kb/documents/{path}` | 同上传 | 标记删除，返回 204 |

URL 中每段文档路径分别做百分号编码，目录分隔符保留为 `/`，例如 `notes/hello%20world.md`。上传表单的 `path` 传原始相对路径。缺少生效版本时，预览返回 404。

网关先持久化 `kind=ingest` 的父请求，再向 CreateDocument 传入其 ID 和当前消费者。父请求在提交成功时标为 `ok`，后续解析、切块与发布结果以任务状态为准。网关给各 gRPC 调用设置 15 秒时限。知识库不可用时返回 503，到达调用时限时返回 504。实现见 [HTTP handler](../internal/server/kb.go) 与 [gRPC 客户端](../internal/tools/kb/client.go)。

### 10.4 `/admin` [只读接口 v1.0，管理接口 v1.2 起]

v1.0 只有门锁令牌，面板用到的三个只读接口和其他接口一样由它保护。v1.2 起 `/admin` 全部改用管理员凭证，即配置里的 admin token，和消费者身份分开。

| 接口 | 版本 | 行为 |
| --- | --- | --- |
| `GET /admin/requests?consumer_id=&trace_id=&since=&client=&limit=&cursor=` | v1.0 | 请求列表，按 started_at DESC、id DESC 的 keyset 分页 |
| `GET /admin/requests/{id}` | v1.0 | 返回请求详情与全部 `attempts`，0.4.0 起返回直接子请求数组 `children` |
| `GET /admin/capabilities` | v1.0 | 当前生效的上游与能力配置，不含密钥 |
| `GET /admin/traces/{trace_id}` | v1.1 | 一个 trace 下的全部请求与子请求，汇总调用次数、token、成本、耗时；评测按题读取 |
| `POST /admin/plans`、`PUT /admin/plans/{id}` | v1.2 | 创建、修改套餐；修改时同事务写 `entitlement.v1`（v1.4 起） |
| `POST /admin/consumers`、`POST /admin/consumers/{id}/disable` | v1.2 | 创建消费者时同事务创建余额为 0 的钱包（v1.3 起）；禁用同样发权益事件 |
| `POST /admin/consumers/{id}/keys`、`DELETE /admin/keys/{id}` | v1.2 | 签发 Key（返回一次明文）、撤销 |
| `POST /admin/consumers/{id}/grants`、`DELETE /admin/grants/{id}` | v1.2 | 授予、收回文档读写权限；同事务写 `entitlement.v1`（v1.4 起） |
| `POST /admin/consumers/{id}/topup` | v1.3 | 一个事务里插入充值流水、更新钱包；提交后执行结算脚本刷新 Redis 余额 |
| `GET /admin/usage?consumer_id=&day=` | v1.4 | 读 `usage_daily` |
| `GET /admin/reconcile` | v1.4 | 返回余额与流水合计不一致的钱包、已结束但未扣费的请求数、outbox 积压数、死信数 |
| `POST /admin/dlq/{topic}/replay` | v1.4 | 把死信重新投回原 topic |

只读接口实现见 [internal/admin](../internal/admin/admin.go)，响应类型与账本读模型显式定义。管理响应时间统一序列化为 UTC。列表默认 50 条、最多 100 条，since 接受 RFC3339 时间并包含边界；next_cursor 为空表示末页，非空游标用于相同过滤条件的下一页。非法查询参数返回 400 与 field。详情在一致快照中按 seq 读取全部 attempts，并按 started_at、id 升序读取直接子请求。请求记录包含 project_id、consumer_id、caller_id、parent_request_id 和 kind。缺失请求返回 404。能力响应白名单包含 api_key_env 变量名，密钥值始终由环境变量留在服务端。认证与 /v1 共用 identity 中间件。面板遇到 401 清除本地令牌并回到输入界面。

接口集成测试将真实 PG 的 HTTP 响应与 web/src/api/fixtures 中的 JSON 对象表达式对比；夹具以 TypeScript 模块保存，使用 satisfies 检查页面共用类型及状态字面量联合类型。修改序列化字段会触发 Go 夹具差异；同步夹具后 TypeScript 检查类型兼容性。

## 11. 技术栈

| 用途 | 选型 | 说明 |
| --- | --- | --- |
| HTTP | `github.com/gin-gonic/gin` | SSE 用 `c.Writer` 加 `Flush` 手写 |
| PG | ParadeDB（PG 17，`pg_search`、`vector`、`pg_trgm`）；网关用 GORM（底层 pgx） | 网关的数据访问规则见下方 |
| 迁移 | `github.com/pressly/goose/v3` + 纯 SQL | 两个 schema 各一个目录、各一张版本表，见第 7.2 节 |
| Redis | `github.com/redis/go-redis/v9` | Lua 脚本用 `redis.NewScript`，EVALSHA 失败时自动回退 EVAL |
| Kafka | `github.com/twmb/franz-go` | 幂等 producer；consumer group 手动提交 offset |
| MCP | `github.com/modelcontextprotocol/go-sdk` v1.8.0 | 无状态模式 + JSON 响应，见第 6.2 节 |
| gRPC | `google.golang.org/grpc`、Python `grpcio`，`buf` 生成两种语言的代码 | 网关 → 知识库，见第 6.3 节 |
| 委托令牌 | `github.com/golang-jwt/jwt/v5`（EdDSA）、Python `PyJWT` | 网关签发，知识库验证 |
| 知识库 | Python 3.12 + uv、`grpcio`、`psycopg` 3、`pgvector`、`httpx` | 不用 ORM，SQL 直写 |
| 文档解析 | HTML 用 `markdownify` 与 `beautifulsoup4`（MIT），PDF 用 `pymupdf4llm` 与 `PyMuPDF`（AGPL-3.0 或 Artifex 商业许可证） | 锁定版本见 [Python 依赖](../kb/pyproject.toml)。PDF 使用规则提取 |
| 配置 | `github.com/spf13/viper` | v1.0–v1.1 能力配置在 YAML；v1.2 起移入 PG、在面板编辑；上游密钥始终只从环境变量读 |
| 控制面板 | React + TypeScript + Vite；Node 由 mise 固定版本，npm + `package-lock.json` | 构建产物经 `go:embed` 打进网关二进制，见第 6.7 节 |
| 工具版本 | mise（`mise.toml`） | Go、Node、goose、golangci-lint、Python、uv、buf 与 Go 代码生成器固定版本，本地与 CI 一致 |
| CI | GitHub Actions | 按改动范围运行 Go、前端、Python 知识库、Protobuf 生成一致性和迁移只追加检查，统一汇总到 CI acceptance |
| 日志 / 指标 | `log/slog`（JSON）、`prometheus/client_golang` | 每行日志带 `request_id`、`consumer_id`、`upstream`、`attempt` |
| 测试 | `testcontainers-go` 启动真实 PostgreSQL，Go 测试内回放录制流并注入故障 | 0.3.0 回退、错误帧和并发故障场景见 [代理测试](../internal/proxy/)；整体验收使用真实上游。知识库用 pytest 测试 gRPC 与真实 ParadeDB。Redis 与 Kafka 集成测试随对应版本引入 |

上游 HTTP 调用用标准库 `net/http`，不引入供应商 SDK。

数据访问只有一个 `*gorm.DB`，模型 API 和原生 SQL 共用连接池和事务：

| 写法 | 用在哪里 |
| --- | --- |
| gorm 模型 API | 管理类增删改查（套餐、消费者、Key）；权益加载（消费者 + 套餐 + Key）；插入 `requests`；请求列表与详情（详情使用只读快照事务） |
| gorm 事务 + 模型 API | 请求结束（批量插入 `attempts` + 更新 `requests` 终态，v1.4 起同时插入 outbox）；权益变更（更新套餐或消费者、`version + 1` + 插入 outbox）；充值（插入流水 + `gorm.Expr("balance + ?")` 更新钱包）；relay 取行用 `clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}` |
| `Raw` / `Exec` 原生 SQL | [清扫](../internal/ledger/queries.go)批量标记（v1.4 起在事务内使用 `UPDATE ... RETURNING`）；settler 的 CTE（插入流水 + 按插入结果扣余额）；rollup 的 `ON CONFLICT DO UPDATE` 累加；对账聚合查询 |

原生 SQL 集中放在对应包的 `queries.go` 里，以常量加注释的形式出现，集成测试覆盖每一条。表结构只由迁移文件定义（第 7.2 节），不用 `AutoMigrate`。

## 12. 目录结构

现有包职责由 [README 包地图](../README.md#包地图) 维护。

后续新增目录按能力版本引入：

| 版本 | 新增目录与职责 |
| --- | --- |
| 1.0.0 | `internal/mcpserver/`（MCP 工具注册、过滤与守卫） |
| v1.1 | `eval/`（检索评测） |
| v1.2 | `internal/entitlement/`、`internal/delegation/`、`internal/pricing/`、`internal/tools/httptool/`（权益、委托、价格与 HTTP 工具） |
| v1.3 | `internal/admission/`（分布式准入） |
| v1.4 | `cmd/worker/`、`internal/outbox/`、`internal/settle/`、`internal/rollup/`（异步结算与汇总）、`cmd/fakeupstream/`（完整演示的可控故障上游） |
| v1.5 | `demo/`（端到端评测与压测脚本） |

规模估计（不含测试）：

| 部分 | 行数 |
| --- | --- |
| 身份、权益、配置、路由 | ~450 |
| 尝试循环、回退、SSE 转发 | ~500 |
| 协议 IR 与两套编解码 | ~800 |
| Redis 准入与 Lua | ~350 |
| 账本、outbox、relay | ~350 |
| settler、rollup、清扫、对账 | ~400 |
| MCP、知识库工具、HTTP 工具、委托令牌 | ~450 |
| admin | ~300 |
| fakeupstream（v1.4 完整演示） | ~300 |
| SQL 迁移、proto | ~300 |
| **Go 合计** | **~4.1k** |
| 知识库（Python）：服务端、入库、检索、装载 | ~1.3k |
| 控制面板（TypeScript），v1.0 的三类页面 | ~800 |
| 评测（Python） | ~500 |

## 13. 里程碑

v1.0 的里程碑见 [MVP.md](MVP.md) 第 2.6 节；版本划分、每个版本的验收标准和改动面见第 4 节。

## 14. 验收演示与评测

### 14.1 完整演示 [v1.4 起]

v1.0 的验收见 MVP.md 第 2.4 节。

1. `docker compose up`：PG、Redis、Kafka、gw-a、gw-b、worker、fakeupstream、kb。`chat-default` 的主候选指向假上游，备用指向真实供应商。
2. 创建两个套餐（`personal` 关闭余额强制，`app-basic` 开启），创建消费者 `codex@mac`（header 身份）和 `user-42`（api_key 身份），给 `user-42` 充值。
3. **两种协议**：pi 用 Chat Completions 接入，Codex 用 Responses 接入，同时指向网关；两者都能完成带工具调用的多轮对话。把主候选切到 Responses 协议的假上游，两个客户端照常工作，请求详情里 `protocol_in` 和 `protocol_out` 不同。
4. **知识库**：上传语料，轮询任务直到完成。pi 的 `mcp.json` 指向 `/mcp`，提问时调用 `search_knowledge`、`grep_knowledge` 和 `web_search`，回答带 `kb://` 引用；请求详情里工具调用下挂着 embedding 和 rerank 子请求，费用记在 pi 的消费者名下。用一个没有知识库前缀的套餐访问，`tools/list` 为空，手工构造的 `tools/call` 返回工具错误。再上传一份同路径的损坏文件：任务失败，检索仍返回旧版本。
5. **并发准入**：压测脚本同时向 gw-a 和 gw-b 为 `user-42` 发 20 个流式请求，同一时刻在途数不超过套餐上限，其余返回 429 `consumer_concurrency`。把假上游的 `max_concurrency` 调到 3，演示 `upstream_capacity` 换候选。
6. **实例崩溃**：有流式请求在 gw-a 上时 `kill -9` gw-a。30s 内租约回落；清扫任务把请求标为 `abandoned` 并按预留额结算；`pending` 回到 0。
7. **余额**：把 `user-42` 的余额充到只够 3 次请求，并发发 10 次，最多 3 次通过准入，其余返回 402；结算完成后余额与流水合计一致，透支量在第 2.2 节的上界内。
8. **Kafka 停机**：停掉 Kafka 5 分钟，期间请求照常完成，`/admin/reconcile` 显示 outbox 积压在增长、`pending` 在增长；恢复后积压清零，余额补扣完成。
9. **relay 与 settler 崩溃**：用故障注入开关让 relay 在“发送成功、提交前”退出，让 settler 在“PG 提交后、offset 提交前”退出。重启后对账为零：没有重复扣费，没有漏扣。
10. **撤销**：撤销 `user-42` 的 Key，1 秒内下一次请求返回 401；停掉 Kafka 再撤销，30s 内生效。
11. **回退与断流**：假上游切到 `429`，请求自动走备用，详情里两次 attempt；切到 `break_after_n_tokens`，客户端收到半段回答和错误帧，记录为 `broken_after_output`，按预留额结算。
12. **用量**：`/admin/usage` 和 `/admin/requests` 逐条对上刚才发生的事。
13. **滚动重启**：pi 正在流式输出时，依次重启 gw-a 和 gw-b；在途对话输出完整，新请求落到另一个实例。

### 14.2 评测

评测对象是已经在日常使用的系统，分两个阶段。

**v1.1 评测基线**：用自己上传的真实文档和自己真实问过的问题，整理 30–50 题，标注 gold chunk。评测程序直接调用 gRPC `Search`，比较纯向量、混合、混合 + 重排的 Recall@5、MRR@10，以及每题的 embedding、rerank 成本。目的是在小规模上把评测流程和 trace 读取跑通。

**v1.5 联合评测**：固定模型和 Agent，只改变 Agent 手里的工具和检索配置，在同一批任务上同时测任务成败、token、成本和证据召回。

- **语料**：语料必须是模型训练时没见过的，否则模型凭记忆就能答对，检索的作用被掩盖。做法是先写一份 YAML 世界模型，描述一家虚构公司的服务、依赖、告警、错误码、端口、负责团队和规范；再由 LLM 渲染成几百份运维手册、架构文档、故障复盘和编码规范；另配一个小代码仓库（服务配置、告警规则）。题目和参考答案从 YAML 生成，可以程序判定。
- **埋点**：

  | 埋点 | 测什么 |
  | --- | --- |
  | 已废弃的旧版手册 | 只返回生效版本 |
  | 名字相近的告警 | 重排 |
  | 只出现一次的错误码 | grep |
  | 需要跨两篇文档才能回答的问题 | 多跳检索 |
  | 按团队划分的目录与标签 | 文档授权隔离 |

- **任务**：问答（按事实判定）；文档生成（给一段告警现场，写排查与处置方案，按清单检查步骤、命令、升级对象）；代码改进（按内部规范修改配置或加告警规则，用校验脚本或测试判定）。
- **对照组**：

  | 组 | 工具 | 回答的问题 |
  | --- | --- | --- |
  | A0 | 无知识工具 | 基线 |
  | A1 | `grep_knowledge` + `read_document` + `list_knowledge` | grep 式搜索够不够 |
  | A2 | 只有 `search_knowledge` | 经典 RAG 作为一个工具 |
  | A3 | 全部工具 | 组合效果；Agent 能否选对工具 |
  | A2、A3 内部 | 纯向量 / 混合 / 混合 + 重排 / 加邻块扩展 | 检索层每一步的价值 |

- **工具返回的旋钮**：`top_k`、片段长度、邻块扩展、先给摘要再按需展开。每个旋钮同时影响 token 和成功率，结果画成质量–token 曲线。
- **指标**：任务成败；输入、输出 token 与成本（含 embedding、rerank 子调用）；轮数与各工具调用次数；**证据召回**（Agent 看到过的所有工具输出是否覆盖 gold chunk，对 grep 组和 search 组同样适用）；找到第一条证据前消耗的 token；跳过检索率与重复检索率。
- **运行方式**：pi 的 provider 和 MCP `headers` 支持环境变量取值，每个任务用不同的 `TRACE_ID` 启动一次无交互的 pi，指标从 `/admin/traces/{trace_id}` 和工具的 `structuredContent` 读取，Agent 端不改动。

### 14.3 测量项

每个数字都写明测量条件（机器、并发数、上游类型）：

- 网关额外开销：经网关与直连假上游的首个有效内容延迟，p50/p99；同协议透传与跨协议转换各测一组。
- 准入正确性：N 个并发客户端打两个实例，抽样记录的在途数最大值不超过上限。
- 结算吞吐：单个消费者每秒 M 个请求时，同步扣余额与 outbox + 分区批量扣余额的 PG 行锁等待时间对比。
- 故障注入：每种崩溃点各跑 K 轮，对账差异为零。
- RAG：第 14.2 节的质量–成本–延迟表。

## 15. 参考项目对照

| 项目与位置 | 它的做法 | 本项目的取舍 |
| --- | --- | --- |
| magpie `internal/gateway/ir.go` | 四种协议共用 Part / Event / collector 的中间格式 | 采用同一结构，只保留 Chat 与 Responses 需要的字段 |
| higress `ai-proxy/provider/claude_to_openai.go` | 每对协议一个直接转换器 | 对比项：N 种协议需要 N² 个转换器 |
| higress `ai-quota/main.go` | 请求前检查余额大于 0，结束后 `DecrBy` 实际用量 | 改为准入时预留、结束时补差，并发透支有上界 |
| new-api `service/billing_session.go` | 预扣 → 结算补差 → 失败退款 | 沿用生命周期，扣余额改为 outbox + Kafka 异步 |
| new-api `model/utils.go` | 进程内累加，定时批量写库 | 对比项：崩溃丢失累加；这里事件先落 outbox |
| litellm `db_transaction_queue/redis_update_buffer.py`、`pod_lock_manager.py` | 增量写 Redis 缓冲，抢锁的实例批量写库，避免死锁 | 同一个热点行问题，这里用 Kafka 分区保证单消费者串行 |
| litellm `hooks/parallel_request_limiter_v3.py` | 每个请求一个槽 id + TTL，释放只删自己的槽 | 采用同一做法，增加长流式请求的续期 |
| OpenViking `openviking_gateway/lua/` | 脚本里用 `redis.call('TIME')`，写入前校验租约持有者 | 所有租约脚本以 Redis 服务端时间为准 |
| WeKnora `internal/mcpserver/server.go` | 无状态 Streamable HTTP；tool filter 管 `tools/list`，handler middleware 管 `tools/call` | 同样分开管列表和调用；官方 SDK 下改为按请求构造只含允许工具的 server，加 receiving middleware 做记账 |
| WeKnora `application/service/knowledge_create.go`、`knowledge_housekeeping.go` | 先写数据库、再单独入队 asynq；靠定时清扫恢复卡在 pending 的行 | 对比项：这是 outbox 要解决的双写问题 |
| higress `mcp-server`（REST-to-MCP） | 配置化请求模板，路径参数按段转义并拒绝 `..` | HTTP 工具采用同样的模板与转义规则 |

## 16. 第二阶段

- **JWT 身份**：校验产品方 JWKS，`sub` 映射消费者，套餐取 claim。
- **告警与 webhook**：新的 consumer group 消费 `usage.v1`，余额越过阈值时通知产品方，同一阈值每天只通知一次。
- **跨客户端记忆**：记忆作为知识库里一个可写路径，`remember` 工具写入 `memory/{consumer}/...`，检索复用 `search_knowledge`。

## 17. 待定事项

- pi、Codex 内置 MCP 客户端的协议版本，以及它们的 `Accept` 请求头是否满足无状态模式的要求，实现 v1.0 时先连通再定。
- 预留额估算的系数（字节数 / 3）用真实请求校准。
- outbox 已发布行的清理方式：定时 `DELETE` 还是按天分区后整区删除。
- v1.5 世界模型的规模、文档类型配比与题型配比。
- embedding 维度写死在 `kb.chunks.embedding vector(1024)`。换成维度不同的模型需要一次迁移，届时再定是加一列新维度的向量，还是按模型分表。
