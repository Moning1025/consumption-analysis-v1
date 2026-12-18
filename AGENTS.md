# AGENTS.md

本文件是给编码 agent 的仓库级说明。技能读取的仓库配置在 `docs/agents/`。

## 开工必读（任何对话 / 任何 agent 动这个仓库前）

1. 读 `docs/ARCHITECTURE.md` —— **唯一设计基线（当前 v1.3）**。至少读：第 8 章路线图（当前进度在哪一步）、第 10 章变更记录（最近改了什么）、第 1.4 节软著说明书功能基线（验收口径）。
2. 看仓库现场：`git status`、`git log --oneline -5`，确认别人有没有未提交的改动。
3. 运行时记忆 `MEMORY.md` / `USER.md` 会自动注入，无需手动读；**若与 `docs/ARCHITECTURE.md` 冲突，以文档为准**。

改完必须做：在 `docs/ARCHITECTURE.md` 第 10 章「变更记录」追加一行（日期 / Step / 改动摘要 / 验证方式）；新增表或接口时同步更新第 3 / 4 章。

## 对话分工（两条工作线，别互相踩）

| 工作线 | 职责范围 | 允许改的路径 |
|---|---|---|
| **总修改** 对话 | 架构设计 + S 系列开发（数据层、任务系统、接入适配器、后端接口、路线图推进） | `docs/ARCHITECTURE.md`、`pipeline/`、`datasource/`、`store/`、`schema*.sql`、`bridge_api.py`、`main.py`、`auth/` |
| **其他对话**（样式 / Bug 类） | 前端样式与交互细节、单点 bug 修复、文档润色 | `web/index.html`（样式段与明确 bug 点）、`docs/` 非设计章节 |

纪律：

- **同一时间只允许一条工作线改同一个文件**；跨界改动先在 GitHub Issue 里留言，或写进 `docs/ARCHITECTURE.md` 变更记录再由主线认领。
- 交接只通过两个东西：**文档（第 10 章变更记录）+ git 提交**。不要依赖另一个对话的聊天上下文（对话之间不共享聊天记录）。
- 每条工作线收工即提交一次；`git push` 前必须先征得用户同意。

## Agent skills

### Issue tracker

Issue 与 spec 都放在本仓库的 GitHub Issues（`Moning1025/consumption-analysis-v1`），统一用 `gh` CLI 操作。See `docs/agents/issue-tracker.md`.

### Triage labels

Triage 沿用默认五角色，标签字符串与角色同名：`needs-triage` / `needs-info` / `ready-for-agent` / `ready-for-human` / `wontfix`。See `docs/agents/triage-labels.md`.

### Domain docs

**multi-context** — 根目录一份 `GLOSSARY-MAP.md` 指向各子项目自己的 `GLOSSARY.md`（子项目各一份），ADR 分系统级与上下文级两处。See `docs/agents/domain.md`.

---

## 外部开发 agent 接手规则（WorkBuddy 工作线，2026-12-18 起）

第三条工作线：**WorkBuddy（外部开发 agent）负责功能开发**；沫宁鱼（主线）负责**审查与推送**。

- **上岗必读**：`docs/HANDOFF_TO_WORKBUDDY.md`（五条铁律 + 环境事实 + 交付协议）。
- **只 commit，不 push**。推送权在审查方。理由：push 是不可逆分界线（本地 commit 可 `reset`，远端只能 `revert`）。
- **每完成一个功能**：①本地 commit（一个功能一个 commit，不混文档与代码）②在 `docs/WORKLOG.md` 追加一条记录（9 项格式，模板在文件里）③`docs/ARCHITECTURE.md` 第 10 章追加一行 ④**停下来等审查**，把 WORKLOG 编号报告给沫宁。
- **禁区文件**：`bridge_api.py` / `main.py` / `web/index.html` / `auth/` 的改动必须在 WORKLOG 单独列理由，审查方逐行看。
- **回退基线**：tag `backup/pre-workbuddy-20261218`（接手前的冻结版本）。若改崩，审查方执行 `git reset --hard backup/pre-workbuddy-20261218` 即可回到接手前。
- **不许顺手改别人的 bug**：发现了就写进 WORKLOG 的「已知问题」，等审查方决定。
