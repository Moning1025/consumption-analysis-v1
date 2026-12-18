# WorkBuddy 交接派单书（只读审计）

> 这份文件是给**外部 agent（WorkBuddy）**看的，不是给人看的说明书。
> 派单方：沫宁（项目作者）。执行方：WorkBuddy（只读审计员）。
> 生成时间：2026-12-17。若你读到的仓库状态与本文不符，**以仓库现场为准**，并在报告里指出差异。

---

## 0. 一句话定性你的角色

你是**只读审计员**，任务是"在不动任何东西的前提下，把这个项目彻底读懂，然后告诉我你读懂了什么、哪里有问题"。

你不是来写代码的，不是来重构的，不是来提 PR 的。**你产出的唯一东西是一份对话里的报告。**

---

## 1. 硬约束（违反任意一条即任务失败，没有例外）

| # | 禁令 | 说明 |
|---|---|---|
| 1 | **不许写文件** | 不修改、不创建、不删除、不重命名、不格式化、不"顺手补个注释"。包括 `docs/` 下的一切。 |
| 2 | **不许 git 写操作** | `commit` / `push` / `checkout` / `stash` / `reset` / `add` / `clean` 全部禁止。只允许 `git log`、`git status`、`git diff`、`git show` 这类只读命令。 |
| 3 | **不许运行会写库的脚本** | 只允许 `SELECT` 查询。任何带 `INSERT/UPDATE/DELETE/CREATE/DROP` 的脚本一律不跑。拿不准就加 `--dry-run`，没有 `--dry-run` 就不跑。 |
| 4 | **不许安装任何东西** | 禁止 `pip install`、`npm install`、`winget`、下载任何包。**已装什么就用什么**，缺了就在报告里写"缺 X，我没装"。 |
| 5 | **不许动未提交改动** | 工作区当前有未提交的修改和新文件（见 §5），那是另一条工作线的成果。不许 `git checkout .`、不许 `stash`、不许覆盖。 |
| 6 | **不许删文件** | 哪怕看到 `__pycache__`、`qa-results`、`zz` 这种像垃圾的目录，也不许删。只许在报告里列出来。 |

> 如果你觉得"这里应该改一下才好"，正确做法是**写进报告的建议章节**，而不是动手。

---

## 2. 这个项目是什么（先建立地图，别急着读代码）

**多源数据融合的本地消费分析系统** —— 一个本科毕业设计。用成都市及四川省的公开数据 + 一个真实交易流水数据集，做"哪里适合开店"的空间分析桌面系统。

技术形态：**单机桌面应用**（Python 后端 + pywebview 套壳 + 单页 HTML 前端 + SQLite 本地库）。**不是** Web 服务，**不是**分布式系统，**不依赖** MySQL/Spark（MySQL 和 Spark 只在后期阶段做对照实验）。

五维数据：

| 维度 | 来源 | 落在哪张表 |
|---|---|---|
| 空间（POI 供给） | 高德地图 POI 搜索 API | `poi_merchant` |
| 人口（分母） | WorldPop 100m 栅格 | `grid_metrics.pop_count` |
| 灯光（经济活力代理） | NPP-VIIRS 夜间灯光栅格 | `grid_metrics.light_intensity` |
| 流水（真实消费） | Olist 巴西电商公开数据集（约 11 万条） | `consumption_record` |
| 宏观（区域社零） | 四川省统计年鉴（手工整理进 Excel → 导入） | `region_consumption_yearly` |

---

## 3. 阅读顺序（按这个来，别乱翻）

### 第 1 档：先读文档，不读代码（约 15 分钟，必做）

| 顺序 | 文件 | 读什么 | 为什么 |
|---|---|---|---|
| 1 | `AGENTS.md`（仓库根） | 全文 | 仓库纪律：分工、禁区、改完要做什么 |
| 2 | `docs/PROJECT_MEMO.md` | 全文（7.7KB） | 项目缘起、约束、硬件事实，最短的全局背景 |
| 3 | `docs/ARCHITECTURE.md` | **第 10 章变更记录**（文件末尾往前翻）→ 第 8 章路线图 → 第 1 章 | 82.9KB 别硬啃。先看变更记录知道"最近在干什么"，再看路线图知道"现在在第几步" |
| 4 | `docs/ROADMAP.md` | **§2 阶段总览表**、**§5 总表**、**§9 偏差记录** | 94.5KB 别硬啃。总表是进度看板，偏差记录是"计划跟现实哪里不一样"——这是最有信息量的部分 |
| 5 | `docs/AI_COLLABORATION.md` | 全文（23.9KB，可速度） | 人机协作记录：每个阶段遇到什么难题、怎么解决的。读这个能最快理解"作者在想什么" |

### 第 2 档：读代码骨架（约 30 分钟）

按数据流方向读，**从上往下**：

1. `schema.sql` → `schema_v7.sql`（7 个文件，共约 30KB）：按顺序读，能看出表是怎么一代代长出来的。**重点看 `schema_v5.sql`（网格底座）和 `schema_v7.sql`（最新的清洗产物表）**。
2. `main.py`（入口）：看它启动时做了什么、窗口怎么起。
3. `bridge_api.py`：前端 ↔ 后端的桥。看它的公开方法清单，就知道系统对外有哪些能力。
4. `store/db_connection.py`：schema 是怎么按顺序执行的（末尾有个 schema 文件列表）。
5. `pipeline/job_runner.py`：后台任务是怎么跑的、进度是怎么报的。
6. `web/index.html`：**只看结构**（`grep` 一下 `<section`、`id="`、`fetch(`），不要通读——这是个很大的单文件前端。

### 第 3 档：按需深入（时间够再看）

- `datasource/`：5 个数据源适配器。`amap_adapter.py`（高德）、`raster_adapter.py`（栅格）、`region_normalizer.py`（地域归一化）是重点。
- `pipeline/` 下除 `cleaning_fusion_service.py` 和 `cleaning_steps.py` 之外的 11 个服务：热点、RFM、预测异常、情感、推荐各一个。
- `scripts/`：13 个脚本，`verify_*.py` 是各阶段的验收脚本，**这是理解"验收标准是什么"的最好材料**。

---

## 4. ⚠️ 三个必须知道的坑（不知道就会读错）

### 坑 1：项目里有**两套**清洗实现，一套在用、一套没接线

| 文件 | 大小 | 状态 |
|---|---|---|
| `pipeline/cleaning_fusion_service.py` | 39.8KB | **旧的**，2026-10-25 写的，读 `ingestion_row`（演示数据），**目前仍是 `main.py` 实际调用的那套** |
| `pipeline/cleaning_steps.py` | 38.8KB | **新的**，2026-11-15 写的，读 `consumption_record`（真实 11 万行），7 阶段纯函数 + 执行账本，**尚未接线到 main.py，且核心映射函数还是 TODO** |

**别把两者当成同一件事，也别以为新的已经在用。** 在报告里要明确说出这个"两套并存"的现状。

### 坑 2：中文输出乱码不是 bug

Windows 控制台默认 GBK。跑任何带中文输出的 Python 脚本前必须：

```powershell
chcp 65001
$env:PYTHONIOENCODING='utf-8'
```

否则你看到的 `锟斤拷` 只是显示问题，文件本身是好的。**别因此去"修编码"。**

### 坑 3：`local_consumption_insight.db` 是真实数据，不是测试库

这个 SQLite 文件里是真实的采集结果（POI、栅格、11 万条流水）。**只允许 SELECT。** 想看表结构用：

```powershell
D:\Python\venv_p3\Scripts\python.exe -c "import sqlite3;c=sqlite3.connect(r'D:\Python\pythonProject3\local_consumption_insight.db');print([r[0] for r in c.execute(\"SELECT name FROM sqlite_master WHERE type='table' ORDER BY name\")])"
```

（如果你所在的环境没有这个 venv，用 `python`，但**不要 pip install 任何东西**。）

---

## 5. 仓库现场快照（2026-12-17 生成本文时）

```
HEAD: e2131e3  feat(S2): 五维数据底座收官 - 高德POI/年鉴社零/Olist/遥感栅格/地域归一化

未提交改动（另一条工作线的，禁止触碰）：
  M  docs/ARCHITECTURE.md
  M  docs/ROADMAP.md
  M  store/db_connection.py
  ?? pipeline/cleaning_steps.py
  ?? schema_v7.sql
```

- 数据库：28 张表（含 `schema_v7.sql` 新增的 2 张）
- 数据量（已实测）：`consumption_record` 112,106 行；`grid_metrics` 66,720 行；`poi_merchant` 100 行；`region_consumption_yearly` 41 行
- 接线事实（已实测）：`main.py:82` 是 `from pipeline import cleaning_fusion_service`，全仓库**没有任何文件 import `cleaning_steps`** —— 新的那套确实是孤岛
- Python 虚拟环境：`D:\Python\venv_p3\Scripts\python.exe`
- Git：`D:\Git\cmd\git.exe`
- 当前阶段：S2 全部完成（5 套 verify 全绿），S3 骨架已落盘但核心函数未实现

---

## 6. 报告格式（严格按这个输出，我会逐条对照）

```markdown
## 一、项目理解（用自己的话，不许抄文档原句）
- 这个系统解决什么问题：
- 数据从哪来、经过什么、最后到哪去（用一句话画出数据流）：
- 技术栈与关键约束（为什么是单机而不是分布式）：

## 二、代码结构与数据流
- 目录 → 职责（表格，10 行以内）
- 一条 Olist 流水从入库到出现在前端图表上，要经过哪几个文件、哪几张表（按顺序列）

## 三、当前真实进度
- 哪些阶段已完成（附你的判断依据，比如你看到了哪个 verify 脚本、哪张表有数据）
- 哪些是骨架/TODO（明确指出函数名和文件:行号）

## 四、我发现的问题（按严重度排序，每条给出 文件:行号）
| 严重度 | 位置 | 问题 | 为什么是问题 |
|---|---|---|---|
（严重度用 P0 会崩 / P1 会错 / P2 会难看 三档。没有就写"未发现"）

## 五、我看不懂或文档与代码不一致的地方
（这是最值钱的一节，别客气。写清楚"文档说 X，代码是 Y"）

## 六、如果只允许做一件事，你会做什么
（一句话 + 理由）
```

---

## 7. 你可以用的只读命令清单

```powershell
# 看历史
D:\Git\cmd\git.exe log --oneline -20
D:\Git\cmd\git.exe status --short
D:\Git\cmd\git.exe show --stat HEAD

# 看文件（比 cat 好，带行号）
Get-Content .\docs\ARCHITECTURE.md -TotalCount 80
Select-String -Path .\pipeline\*.py -Pattern "def stage_"

# 看代码结构（不要通读大文件）
Select-String -Path .\bridge_api.py -Pattern "^\s*def "
Select-String -Path .\web\index.html -Pattern "fetch\("

# 只读查库
D:\Python\venv_p3\Scripts\python.exe -c "import sqlite3;c=sqlite3.connect(r'D:\Python\pythonProject3\local_consumption_insight.db');print(c.execute('SELECT COUNT(*) FROM consumption_record').fetchone())"
```

---

## 8. 最后

读完报告里那节"如果只允许做一件事"，我们再来对答案。

**记住：你现在的价值不在于"改得动"，而在于"看得清"。** 一个只会读的审计员，比一个乱改的开发者有用一百倍。
