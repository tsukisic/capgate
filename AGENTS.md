# 仓库协作约定

本文件写本仓库的协作约束；任务状态以 GitHub Issue 与 Milestone 为准，不在此记录。

## 提交到 GitHub 的内容

仓库文件、提交信息、Issue、PR、评论和 Release 说明只写项目本身的事实：功能与缺陷、设计取舍、行为变化、验证方式与结果。路径写仓库内的相对路径。

## 信息维护位置

- 表结构、配置项、接口契约与行为以代码、SQL 迁移、配置示例与测试为准；运行方式与仓库结构见 [README.md](README.md)。
- 单次改动的内容、取舍与验证证据写在 PR 正文（squash 后成为提交信息）。

## 本地文件与凭证

- 本地草稿文档（`docs/`）、临时配置与密钥文件均由 `.gitignore` 排除，不进入 Git。
- 上游密钥只从环境变量读取（配置项 `api_key_env` 指向变量名），本地放在 `deploy/.env`。不读取或输出 `.env` 中的密钥。
- 自动化测试不调用收费上游。
- 新增依赖精确锁定版本。

## 版本

- 产品版本只在根 `VERSION` 定义。
- Milestone 名即版本号。该 Milestone 最后一个 PR 提升 `VERSION`，由维护者合并，并在 main 上打 `v<VERSION>` tag。

## Git 与 PR

- 提交用 Conventional Commits，描述用中文；scope 用 `gateway`、`kb`、`deploy`、`ci`、`docs`、`repo`。
- PR 标题即 squash 后的提交标题，同样按 Conventional Commits 写；正文按模板，首行每个完成的 Issue 一行 `Closes #N`，相关但未完成的写 `Refs #N`。一个 PR 默认只关闭一个 Issue。
- Issue 带一个 `type:*` 与至少一个 `area:*` 标签，并归入 Milestone。
- 每个 PR 从最新 main 建短分支。迭代期保持 Draft，准备合并时转 ready。
- main 只接受 squash 合并，不直接推送。

## 命令

- `mise install`：安装 `mise.toml` 固定的工具。
- `mise run check:fast`（或 `mise run go:check:fast`）：无需 Docker 的秒级快环，运行格式检查、vet、golangci-lint、`-short -race -shuffle=on -count=1` 单测与 CI 规则测试。
- `mise run check`：全量门禁，含格式、vet、golangci-lint、真实容器集成测试（`-race -shuffle=on -count=1`）、`go mod tidy -diff`、`go mod verify`、`govulncheck` 与 CI 规则测试；需要 Docker。
- `mise run db:migrate`：用 `CAPGATE_DATABASE_URL` 执行 `migrations/`，版本表为 `public.goose_version_capgate`。
- `docker compose -f deploy/docker-compose.yml up --build`：启动数据库、一次性迁移与网关。

Draft 与 ready PR 使用同一套 CI：每个 PR 都运行 Change scope、gitleaks 与 `CI acceptance`；Go 和迁移检查按路径决定，纯文档改动跳过这两项。修改 CI 脚本、workflow 或工具版本会运行全部检查。汇总要求 Change scope 成功、相关作业成功；无关作业允许跳过。旧迁移修改、删除、改名都会失败；追加新迁移允许通过。
