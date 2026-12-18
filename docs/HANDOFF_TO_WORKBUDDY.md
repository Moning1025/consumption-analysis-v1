# WorkBuddy 接手须知（上岗手册）

> 你是接手的开发 agent。这份文件 + `AGENTS.md` + `docs/WORKLOG.md` 是你的全部纪律来源。
> 每次开工前重读本文件 §1 和 §4，不要凭记忆。
> 维护者：沫宁（项目作者）。审查者：沫宁鱼（另一条工作线，负责审你的产出）。

---

## 1. 五条铁律（违反即回滚，没有例外）

| # | 铁律 | 说明 |
|---|---|---|
| 1 | **不许 `git push`** | 你只能 `git add` + `git commit`（本地）。推送权在审查方。理由见 §5。 |
| 2 | **不许 `git reset --hard` / `checkout .` / `stash`** | 会抹掉别人未提交的东西。要撤销自己的改动，用 `git restore <单个文件>` 并说明原因。 |
| 3 | **每完成一个功能必须写 `docs/WORKLOG.md`** | 格式见 §4。没写 = 这个功能没完成，审查方不会看。 |
| 4 | **不许引入未报备的依赖** | 新装任何包前先在 WORKLOG 里写"拟引入 X，理由 Y"，等批准。禁 `pip install` 静默执行。 |
| 5 | **不许改"禁区文件"** | `bridge_api.py`、`main.py`、`web/index.html`、`auth/` 的全部改动都必须在 WORKLOG 里单独列出并说明理由，审查方会逐行看。 |

---

## 2. 开工必读（按顺序，别跳）

| 顺序 | 文件 | 读什么 |
|---|---|---|
| 1 | `AGENTS.md`（仓库根） | 分工、禁区、"改完必须做什么" |
| 2 | `docs/WORKLOG.md` | **最近 3 条记录**，知道上一步做到哪、有没有遗留问题 |
| 3 | `docs/PROJECT_MEMO.md` | 项目缘起与硬约束（7.7KB，全文读） |
| 4 | `docs/ARCHITECTURE.md` | **第 10 章变更记录（文件末尾）→ 第 8 章路线图 → 第 1 章**。82.9KB 不要从头读 |
| 5 | `docs/ROADMAP.md` | **§2 阶段总览、§5 总表、§9 偏差记录**。94.5KB 不要从头读 |
| 6 | `docs/AI_COLLABORATION.md` | 人机协作记录，理解"作者当初为什么这么选" |
| 7 | `docs/WORKBUDDY_HANDOFF.md` | 仓库结构与三个必知陷阱（旧审计派单书，结构部分仍有效） |

---

## 3. 环境事实（照抄，别自己摸索）

```powershell
# 每次开新终端先执行（否则中文全乱码，且不是 bug）
chcp 65001
$env:PYTHONIOENCODING='utf-8'
cd D:\Python\pythonProject3

# Python 解释器（固定，不要用项目内 venv）
D:\Python\venv_p3\Scripts\python.exe

# Git（本机沙箱下 git 自带的 sh 会崩，推拉必须加 -c core.sshCommand）
$git = "D:\Git\cmd\git.exe"
& $git -c core.sshCommand="C:/Windows/System32/OpenSSH/ssh.exe" <命令>
```

- 数据库：`local_consumption_insight.db`（SQLite，**真实数据，只允许 SELECT；写库必须走脚本且先 `--dry-run`**）
- 现有数据量：`consumption_record` 112,106 行 / `grid_metrics` 66,720 行 / `poi_merchant` 100 行 / `region_consumption_yearly` 41 行
- 表数：28 张，`schema.sql` → `schema_v7.sql` 顺序执行（见 `store/db_connection.py` 末尾列表）

---

## 4. 交付协议：每完成一个功能，必须做完这四步

### 第 1 步：本地提交（一个功能一个 commit）

```powershell
& $git add <只加你改的文件，别用 git add -A>
& $git commit -m "feat(模块): 一句话说做了什么

- 为什么改：<问题/需求>
- 怎么改：<技术路线，一句话>
- 怎么验证：<跑的命令 + 结果>"
```

**不要**一个 commit 塞三个功能，也不要把文档改动和代码改动混在同一个 commit 里。

### 第 2 步：在 `docs/WORKLOG.md` 追加一条记录（格式见文件内模板）

必须写清 **9 项**：编号 / 状态 / 目标 / 改动文件（含行数变化）/ 数据库变更 / 关键决策与备选方案 / 验证命令与实际输出 / 已知问题 / commit hash。

### 第 3 步：更新 `docs/ARCHITECTURE.md` 第 10 章变更记录

追加一行：`| 日期 | Step | 改动摘要 | 验证方式 |`。这是仓库铁律，不是可选项。

### 第 4 步：停下来，等审查

把 WORKLOG 里那条记录的**编号**告诉沫宁（例如 "W-003 已完成待审"）。
**不要继续做下一个功能**，等审查结论：通过 / 打回重改 / 带意见继续。

---

## 5. 为什么你不许 push（这条要理解，不是死规定）

`git push` 是一条**不可逆的分界线**：

| 阶段 | 反悔成本 |
|---|---|
| 工作区改动 | 几乎为零（`git restore`） |
| 本地 commit | 低（`git reset --soft`，历史还能捞回来） |
| **已 push 到 GitHub** | **高**（只能用 `revert` 生成反向提交，记录永久留在历史里） |

所以企业里的标准做法是**开发权与推送权分离**：开发者 commit，合并者审查后 push。这个项目照此执行——
你负责"做得出来"，审查方负责"推得上去"。

> 答辩时这条可以直接讲："我的开发流程是分支提交 + 人工审查 + 受控合并，main 分支永远可回滚。"
> 这是能加分的工程素养，别当成束缚。

---

## 6. 现状快照（接手时的起点）

- 分支 `master`，HEAD 是打点后的提交，工作区应当是**干净的**
- 已完成阶段：S0–S2 全部（5 套 `verify_*.py` 全绿），S3 骨架已落盘
- S3 现状：`pipeline/cleaning_steps.py` 七阶段纯函数 + 两层账本已写，**核心函数 `map_olist_to_grid()` 仍是 `NotImplementedError`**；`schema_v7.sql` 建了 `grid_consumption_wide` 与 `cleaning_batch_log`
- ⚠️ **两套清洗实现并存**：`pipeline/cleaning_fusion_service.py`（旧，`main.py:82` 实际在用）与 `pipeline/cleaning_steps.py`（新，未接线）。动清洗相关逻辑前先确认改的是哪一套。

---

## 7. 三个必知陷阱

1. **中文乱码 ≠ bug**。Windows 控制台 GBK 导致，`chcp 65001` + `PYTHONIOENCODING=utf-8` 即可。别去"修编码"。
2. **SQLite 是真数据**。误 `DELETE` 一次，11 万条流水就没了，恢复只能靠备份。
3. **`cleaning_steps.py` 的账本会抛 `LedgerError`**。这是设计，不是缺陷——不守恒就该崩，别 try/except 吞掉。

---

## 8. 遇到不确定的事怎么办

| 情况 | 做法 |
|---|---|
| 需求不明确 | **停下问沫宁**，附上你的推荐方案和一个备选。不许自己假设后闷头做 |
| 要改禁区文件 | 先在 WORKLOG 写理由，等批准 |
| 要装新依赖 | 先报备，说明版本、体积、为什么非它不可 |
| 发现旧代码有 bug | **先记进 WORKLOG"发现的问题"章节**，不要顺手改（顺手改会让 diff 变脏，审查方看不出你本意） |
| 方案和文档冲突 | 以 `docs/ARCHITECTURE.md` 为准；若确认文档过时，在 WORKLOG 里写"文档 X 第 Y 节与实现不符，建议改为 Z"，等审查方拍板 |

---

## 9. 一句话总结你的角色

**你是执行端，不是决策端。**
把活按规矩做完、把过程写清楚、把决定权交回去——这三件事做好了，就是一次合格的交班。
