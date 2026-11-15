# gateway

用 Go 写的 AI 能力网关。Agent 循环留在客户端，循环要调用的、有成本的能力挂在网关后面：模型经 OpenAI Chat Completions 与 Responses 两种协议入口调用，可以互相转换；知识库等工具经 MCP 暴露。每次调用都留下记录，可以在控制面板查看。

v1.0 面向单人自部署：pi、Codex 等客户端把 base URL 指向网关即可使用。

## 文档

- [目标设计](docs/DESIGN.md)：核心抽象、协议层、身份与权益、能力层、数据模型与演进规则。
- [MVP 与演进路线](docs/MVP.md)：v1.0 的范围与里程碑、预留的接缝、之后各版本的目标。
- [协作约定](AGENTS.md)：文档维护规则、提交与 PR 约定。
