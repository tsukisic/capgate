# 仓库协作约定

本文件写本仓库的协作约束；任务状态以 GitHub Issue 与 Milestone 为准，不在此记录。

## 提交到 GitHub 的内容

仓库文件、提交信息、Issue、PR、评论和 Release 说明只写项目本身的事实：功能与缺陷、设计取舍、行为变化、验证方式与结果。路径写仓库内的相对路径。

## 文档

每项会变化的事实有一个维护位置；别处需要时写一两句摘要并链接过去。

| 信息 | 维护位置 |
| --- | --- |
| 设计：对象、不变量、机制、取舍与理由 | [docs/DESIGN.md](docs/DESIGN.md) |
| 版本能力边界、里程碑范围、整体验收、预留接缝 | [docs/MVP.md](docs/MVP.md) |
| 单个任务的验收条件与状态 | GitHub Issue |
| 一次改动的内容、取舍与验证证据 | PR 正文（squash 后成为提交信息） |
| 表结构、配置项、接口形状、目录 | 代码、迁移、配置示例与测试；README 的运行方式与包地图 |

1. DESIGN.md、MVP.md 只描述设计与范围，不写复选框、“已完成”或任务进度日期。标题里的 `[v1.x]` 表示该部分在哪个版本落地。
2. PR 引入的行为、契约、不变量或设计取舍变化，合并前在同一个 PR 里修订 DESIGN.md 或 MVP.md；PR 模板选“无需同步”时写明原因。审查中发现的、与本 PR 无关的既有偏差另开 Issue。
3. 某项实现合并后，把 DESIGN.md 里对应的实现细节副本（建表语句、配置示例、脚本）换成指向仓库文件的链接，保留理由、不变量、契约，以及同一节里尚未落地的部分和它们的版本标记。目录结构随包落地由 README 的包地图接替。DESIGN.md 第 17 节的待定事项解决后，结论写进对应章节并删除条目。
4. 每个 Milestone 的最后一个 PR 附一次文档对账：本版本涉及的 DESIGN.md 章节、MVP.md 对应内容、README 与代码一致。

## 本地文件与凭证

- `reference/` 存放 DESIGN.md 第 15 节引用的参考项目源码，只读，不进 Git。`.planning/` 等 `.gitignore` 列出的本地文件同样不进 Git。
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
