# WORKLOG · 开发落盘记录

> **这是审查的唯一依据。** 审查方（沫宁鱼）只认这个文件里写的内容去对照代码和 diff。
> 写作要求：宁可写得啰嗦，也不许含糊。**"优化了一些代码"这种句子等于没写。**
> 每条记录 = 一个功能 = 一个 commit。做完一条就把状态改成「待审」，通知沫宁。

---

## 记录模板（复制这一段来写新的）

```markdown
## [W-XXX] YYYY-MM-DD · 功能标题（一句话说清做了什么）
- **状态**：进行中 / 待审 / 已通过 / 已打回
- **目标**：这个功能要解决什么问题（写"为什么"，不是"做什么"）
- **改动文件**：
  | 文件 | 变化 | 说明 |
  |---|---|---|
  | `path/to/a.py` | +120 / -30 | 新增 X 函数，删掉旧的 Y |
  | `path/to/b.sql` | 新建 | 新增表 Z 与 2 个索引 |
- **数据库变更**：新增/修改了哪些表、列、索引、约束（没有就写"无"）
- **关键决策**：
  - 选了 A 而不是 B，因为 ___
  - 备选方案 C 被放弃，因为 ___
  - （这一节审查方会重点看，写不出就说明你其实没想清楚）
- **验证方式**（必须可复制粘贴执行）：
  ```
  chcp 65001; $env:PYTHONIOENCODING='utf-8'
  D:\Python\venv_p3\Scripts\python.exe scripts\verify_xxx.py
  ```
  实际输出摘要：`8/8 PASS`（贴关键几行，别贴全文）
- **已知问题 / 未完成**：没有就写"无"
- **commit**：`<7位hash>`
- **自查清单**：
  - [ ] 跑通且无报错
  - [ ] 账本/数据量守恒（涉及数据改动时必勾）
  - [ ] `docs/ARCHITECTURE.md` 第 10 章已追加一行
  - [ ] 没有留下临时文件（如 `_tmp.db`、`*.log`、测试脚本）
```

---

## [W-000] 2026-12-18 · 基线打点（沫宁鱼建立，WorkBuddy 请勿修改本条）

- **状态**：已通过
- **目标**：在第三方开发 agent 接手前，把当前全部工作冻结成一个可回退的远端版本，并建立交接纪律。
- **改动文件**：
  | 文件 | 变化 | 说明 |
  |---|---|---|
  | `schema_v7.sql` | 新建 | S3 产物表：`grid_consumption_wide`（按网格聚合的消费宽表）+ `cleaning_batch_log`（清洗账本） |
  | `pipeline/cleaning_steps.py` | 新建 | S3 七阶段纯函数 + 两层执行账本；`map_olist_to_grid()` 留 `NotImplementedError` |
  | `store/db_connection.py` | +1 | schema 链扩到 7 个文件 |
  | `docs/ARCHITECTURE.md` | +1 行 | 第 10 章变更记录追加 S3 v1.8 |
  | `docs/ROADMAP.md` | 若干 | S2 五行打 ✅、S3 段补「实际落地」小节、§9 偏差记录 +1 行 |
  | `docs/WORKBUDDY_HANDOFF.md` | 新建 | 只读审计派单书（结构说明仍有效） |
  | `docs/HANDOFF_TO_WORKBUDDY.md` | 新建 | 本文档——接手须知（五条铁律） |
  | `docs/WORKLOG.md` | 新建 | 本文件，落盘记录 |
- **数据库变更**：真实库尚未执行 `schema_v7.sql`（下一步由 WorkBuddy 跑 `scripts/apply_schema.py`）
- **关键决策**：
  - 宽表把 `total_consumption` 与 `olist_consumption` **分列存**，因为巴西订单算进成都消费属于伪造数据，分列后前端可切换"只看真实本地流水"
  - 账本守恒口径定为**流水行数**（`input = output + dropped`），网格数是另一个数字，不混进同一等式（112,101 行流水只落进几百个格子，混口径会永远不平）
  - 不建 `cleaning_run` / `cleaned_record` 中间表，因为 11 万行结果再存一份没有查询价值
- **验证方式**：
  ```
  D:\Python\venv_p3\Scripts\python.exe pipeline\cleaning_steps.py --dry-run
  ```
  实际输出摘要：`读入 112101 / 丢 0 / 账本平`；前四阶段耗时 46.6 / 83.6 / 96.9 / 2331.9 ms。
  `schema_v7.sql` 在临时库验证：28 张表、宽表 13 列 + 3 索引，临时库已删。
- **已知问题**：
  - `map_olist_to_grid()` 未实现（第三层，待做）
  - `cleaning_steps.py` 尚未接线到 `main.py`（`main.py:82` 仍 import 旧的 `cleaning_fusion_service`）
- **commit**：`见打点 tag backup/pre-workbuddy-20261218`
- **自查清单**：☑ 跑通 ☑ 账本守恒 ☑ ARCHITECTURE 已追加 ☑ 无临时文件

---

> 下一条从 `[W-001]` 开始。
