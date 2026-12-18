# -*- coding: utf-8 -*-
"""S3 · 清洗与融合流水线（七阶段纯函数 + 执行账本）

=====================================================================
这个文件解决什么问题
=====================================================================
`consumption_record` 里躺着 112,101 条 Olist 巴西订单（source_kind='olist'）。
它们脏、没有经纬度、品类是英文、城市名还带一堆乱码替换符。
这个文件把它们洗成"每个 1km 网格一条汇总记录"，写进 `grid_consumption_wide`，
供 S4 大屏一条 SELECT 就画出热力图和联动图表。

=====================================================================
分层标注（工作区规则 v2）
=====================================================================
- 第一层（沫宁鱼写完整版，老大只跑）：
    StageLedger / RunLedger / LedgerError、stable_index、load_grid_pool、
    read_source_rows、write_wide_rows、log_batch、run_cleaning、命令行
- 第二层（完整版 + 逐行注释 + 必改一处）：
    stage_ingest / stage_deduplicate / stage_impute / stage_align /
    stage_validate / stage_output
- 第三层（老大自己写，这里只给接口和红线）：
    map_olist_to_grid —— 巴西城市名 → 成都网格 ID 的映射逻辑

=====================================================================
执行账本口径（这个系统的底线）
=====================================================================
    读入行数 = 写出行数 + 丢弃行数
    丢弃行数 = sum(drop_reasons.values())

每个阶段结束都对一次账，不平就抛 LedgerError 并立刻中止。
为什么这么较真：答辩时最容易被追问的一句是"你凭什么说你清洗是对的"，
答案不是一个百分比，而是"我每一步丢了多少、为什么丢、丢完还剩多少，账我能对上"。

=====================================================================
为什么每个阶段都写成纯函数
=====================================================================
输入 list[dict] → 输出 list[dict]，不读库、不写库、不碰全局变量。三条理由：
1. 能单独单测（给 10 行假数据就能验一个阶段，不用起整个流水线）；
2. 能在同一份数据上重跑对比（改了阈值，只重跑那一个阶段就能看差异）；
3. 能被 job_runner 拆成 7 个可观测步骤（每步一次 report，进度是算出来的不是 sleep 出来的）。

七个阶段的名字和顺序沿用 `pipeline/cleaning_fusion_service.py` 的
PIPELINE_STAGE_SEQUENCE —— 故意不改，这样 job_run.stage 与前端进度条不用重做。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sqlite3
import sys
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

DEFAULT_DB_PATH = PROJECT_ROOT / "local_consumption_insight.db"


# =====================================================================
# 阶段定义（第一层）
# =====================================================================

STAGE_SEQUENCE: Tuple[str, ...] = (
    "ingest",        # 1 数据接入：有没有值，先过体检
    "deduplicate",   # 2 去重清洗：同一个幂等键只能留一条
    "impute",        # 3 缺失值处理：能补的补，补不了的丢
    "align",         # 4 字段对齐：拆城市/编码修正/类型归一
    "fuse",          # 5 多源融合：流水挂到网格上（第三层在这里）
    "validate",      # 6 质量校验：数值/日期/网格必须站得住
    "output",        # 7 结果输出：聚合成宽表要的元组
)

STAGE_LABELS: Dict[str, str] = {
    "ingest": "数据接入",
    "deduplicate": "去重清洗",
    "impute": "缺失值处理",
    "align": "字段对齐",
    "fuse": "多源融合",
    "validate": "质量校验",
    "output": "结果输出",
}

#: 校验阶段用的默认边界（都能被命令行覆盖，别硬编码在函数里）
DEFAULT_DATE_MIN = date(2016, 1, 1)
DEFAULT_DATE_MAX = date(2019, 1, 1)
DEFAULT_AMOUNT_MAX = 100_000.0


# =====================================================================
# 账本（第一层）：所有阶段共享的"记账本"
# =====================================================================

class LedgerError(RuntimeError):
    """账本不平。出现这个异常说明清洗逻辑吃掉了行却没说清楚，必须停下来查。"""


@dataclass
class StageLedger:
    """单个阶段的账：进多少、出多少、按什么理由丢了多少、花了多久。"""

    stage: str
    rows_in: int = 0
    rows_out: int = 0
    drops: Counter = field(default_factory=Counter)
    fills: Counter = field(default_factory=Counter)
    elapsed_ms: float = 0.0

    def drop(self, reason: str, n: int = 1) -> None:
        """记一笔丢弃。reason 要写"人话"，因为前端日志会原样展示给用户看。"""
        if n > 0:
            self.drops[reason] += n

    def fill(self, reason: str, n: int = 1) -> None:
        """记一笔修补（不是丢弃，是补了默认值）。修补不影响守恒等式，但要留痕。"""
        if n > 0:
            self.fills[reason] += n

    @property
    def dropped(self) -> int:
        return int(sum(self.drops.values()))

    def close(self, rows_out: int) -> "StageLedger":
        """阶段收尾：写入输出行数并核对守恒。这个方法是所有 stage 的固定收口。"""
        self.rows_out = rows_out
        if self.rows_in != self.rows_out + self.dropped:
            raise LedgerError(
                f"阶段 {self.stage} 账本不平：进 {self.rows_in} "
                f"≠ 出 {self.rows_out} + 丢 {self.dropped}（{dict(self.drops)}）"
            )
        return self

    def as_dict(self) -> Dict[str, Any]:
        return {
            "stage": self.stage,
            "label": STAGE_LABELS.get(self.stage, self.stage),
            "rows_in": self.rows_in,
            "rows_out": self.rows_out,
            "rows_dropped": self.dropped,
            "drop_reasons": dict(self.drops),
            "fills": dict(self.fills),
            "elapsed_ms": round(self.elapsed_ms, 1),
        }


class RunLedger:
    """整批清洗的总账。最终 `as_dict()` 的键名就是老大要的那五个字段。"""

    def __init__(self, input_rows: int = 0, batch_identifier: str = "") -> None:
        self.input_rows = input_rows
        self.batch_identifier = batch_identifier
        self.output_rows = 0
        self.drop_reasons: Counter = Counter()
        self.stages: List[Dict[str, Any]] = []
        self.started = time.perf_counter()

    def merge_stage(self, stage_ledger: StageLedger) -> None:
        """把一个阶段的账并进总账。阶段内部守恒 + 总账守恒，两道保险。"""
        self.stages.append(stage_ledger.as_dict())
        self.drop_reasons.update(stage_ledger.drops)

    @property
    def dropped_rows(self) -> int:
        return int(sum(self.drop_reasons.values()))

    @property
    def elapsed_ms(self) -> float:
        return (time.perf_counter() - self.started) * 1000.0

    def finish(self, output_rows: int) -> Dict[str, Any]:
        """收总账。这里再做一次全局守恒，防止阶段间"凭空多出/少了"行。"""
        self.output_rows = output_rows
        if self.input_rows != self.output_rows + self.dropped_rows:
            raise LedgerError(
                f"总账不平：读入 {self.input_rows} ≠ 写出 {self.output_rows} "
                f"+ 丢弃 {self.dropped_rows}（{dict(self.drop_reasons)}）"
            )
        return self.as_dict()

    def as_dict(self) -> Dict[str, Any]:
        return {
            "input_rows": self.input_rows,
            "output_rows": self.output_rows,
            "dropped_rows": self.dropped_rows,
            "drop_reasons": dict(self.drop_reasons),
            "elapsed_ms": round(self.elapsed_ms, 1),
            "batch_identifier": self.batch_identifier,
            "stages": self.stages,
        }


# =====================================================================
# 通用小工具（第一层）
# =====================================================================

#: 编码事故的残留字符：U+FFFD 是"替换字符"，说明原始 CSV 用错编码解码过；
#: U+25A1 是某些字体下显示成方块的占位。两者都出现在 merchant_name 里。
_MOJIBAKE_CHARS = ("\ufffd", "\u25a1")

#: 巴西"城市名, 州缩写"的格式，例如 "Campos Dos Goytacazes, RJ"
_CITY_STATE_RE = re.compile(r"^(?P<city>.+?)\s*,\s*(?P<state>[A-Za-z]{2})$")


def stable_index(name: str, n: int) -> int:
    """把任意字符串稳定映射到 [0, n) 区间的一个下标。

    为什么不用内置 hash()：Python 的 str hash 带**进程级随机盐**（PYTHONHASHSEED），
    同一个城市名今天算 3、明天算 57，重跑结果就不一样了，答辩现场没法复现。
    所以用 md5 取前 8 位十六进制当整数源 —— 同名永远同结果，跨机器也一致。
    """
    if n <= 0:
        raise ValueError("n 必须大于 0")
    digest = hashlib.md5(name.encode("utf-8")).hexdigest()
    return int(digest[:8], 16) % n


def _strip_mojibake(text: Any) -> str:
    """把带乱码替换符的商户名截断成可读部分。

    例："Volta Redonda\ufffd\ufffd48436dad" → "Volta Redonda"
    做法：遇到第一个替换字符就切掉，再清掉尾部残留的分隔符。
    """
    raw = str(text or "")
    cut = len(raw)
    for ch in _MOJIBAKE_CHARS:
        pos = raw.find(ch)
        if pos != -1:
            cut = min(cut, pos)
    cleaned = raw[:cut].strip(" \t|,-_")
    return cleaned or "未知商户"


def _to_float(value: Any) -> Optional[float]:
    """把金额转成 float 并保留两位。转不动返回 None（由调用方决定是丢还是补 0）。"""
    if value is None or value == "":
        return None
    try:
        return round(float(value), 2)
    except (TypeError, ValueError):
        return None


def _to_date(value: Any) -> Optional[date]:
    """把日期文本转成 date。Olist 的 occurred_date 是 'YYYY-MM-DD'，也兼容带时间的串。"""
    if value is None or value == "":
        return None
    text = str(value).strip()
    # 依次尝试：完整串 → 去掉秒后 → 只取日期部分。三种写法覆盖 'YYYY-MM-DD'、
    # 'YYYY-MM-DD HH:MM:SS' 和 'YYYY/MM/DD'，不要用字符串切片猜格式（很容易少一位）。
    for candidate in (text, text[:19], text[:10]):
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d", "%Y/%m/%d"):
            try:
                return datetime.strptime(candidate, fmt).date()
            except ValueError:
                continue
    return None


def _to_datetime(value: Any) -> Optional[datetime]:
    """时间戳转 datetime，用于宽表里"最后一次下单时间"这类展示。失败返回 None。"""
    if value is None or value == "":
        return None
    text = str(value).strip()
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    return None


# =====================================================================
# 网格池（第一层）：给第三层准备的"可落点"清单
# =====================================================================

@dataclass(frozen=True)
class GridRef:
    """一个网格的静态属性。第三层写映射时可以直接拿这些字段做业务判断。"""

    grid_id: str
    lng: float
    lat: float
    pop_count: Optional[int]
    light_intensity: Optional[float]
    road_density: Optional[float]
    poi_count: Optional[int]
    area_km2: Optional[float]


def load_grid_pool(conn: sqlite3.Connection, city_name: str = "成都市") -> List[GridRef]:
    """读出某城市的全部网格，按 grid_id 排序保证顺序稳定。

    排序这一步很重要：第三层如果用"下标取模"来落格，池子的顺序一变结果就全变，
    所以这里先把顺序钉死，让老大写的映射逻辑可复现。
    """
    rows = conn.execute(
        "SELECT grid_id, lng, lat, pop_count, light_intensity, road_density, "
        "poi_count_amap, area_km2 FROM grid_metrics WHERE city_name = ? ORDER BY grid_id",
        (city_name,),
    ).fetchall()
    return [
        GridRef(
            grid_id=r[0],
            lng=float(r[1]) if r[1] is not None else 0.0,
            lat=float(r[2]) if r[2] is not None else 0.0,
            pop_count=int(r[3]) if r[3] is not None else None,
            light_intensity=float(r[4]) if r[4] is not None else None,
            road_density=float(r[5]) if r[5] is not None else None,
            poi_count=int(r[6]) if r[6] is not None else None,
            area_km2=float(r[7]) if r[7] is not None else None,
        )
        for r in rows
    ]


# =====================================================================
# 阶段 1 · 数据接入（第二层：完整版 + 逐行注释）
# =====================================================================

#: 三个必需字段：缺任何一个，这条记录就不是"一笔可分析的消费"。
#: 金额缺了没法算钱；日期缺了没法看趋势；城市缺了没法落到地图。
REQUIRED_FIELDS: Tuple[str, ...] = ("consumption_amount", "occurred_date", "city_region")


def stage_ingest(ledger: StageLedger, rows: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """阶段 1：只做"有没有"，不做"对不对"。

    为什么这里不顺便转类型：转换失败的行要按字段分别记账（金额坏 vs 日期坏），
    混在一个阶段里，账本就说不清"到底谁把行吃掉了"。阶段职责单一，账才清。
    """
    kept: List[Dict[str, Any]] = []                       # ① 通过体检的行
    for row in rows:                                      # ② 逐行看
        missing = [f for f in REQUIRED_FIELDS if row.get(f) in (None, "")]  # ③ 找缺的字段名
        if missing:                                       # ④ 缺了就记账
            ledger.drop("缺字段:" + ",".join(missing))    #    按字段名分桶，方便看"主要缺什么"
            continue                                      #    这条不进入 kept
        kept.append(row)                                  # ⑤ 完整的留下来
    ledger.close(len(kept))   # 收口：这一步会核对"进 = 出 + 丢"，不平直接抛异常
    return kept


# =====================================================================
# 阶段 2 · 去重清洗（第二层，含【必改 A】）
# =====================================================================

#: 【必改 A 所在地】幂等键。默认只用 external_id（Olist 的 "order_id:item_id"）。
#: 改成 ("external_id", "occurred_date") 之后，同一个订单号跨日期就不再算重复 ——
#: 这会改变丢失数量，是一个能看得见结果的实验。
DEDUPE_KEY_FIELDS: Tuple[str, ...] = ("external_id",)


def stage_deduplicate(ledger: StageLedger, rows: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """阶段 2：同一个幂等键只留第一条。

    留第一条而不是留金额最大的那条，理由是：流水是"发生了的事实"，
    重复出现是导入重跑的产物，第一条就是原始事实，后面的都是副本。
    如果同一键的两条金额不一样，说明源数据本身有问题 —— 单独记一个桶，别悄悄吞掉。
    """
    seen: Dict[Tuple, Dict[str, Any]] = {}                # ① 键 → 已保留的那一行
    kept: List[Dict[str, Any]] = []                       # ② 结果
    key_conflict = 0                                      # ③ 金额打架的计数（只统计，不改流向）
    for row in rows:                                      # ④ 逐行
        key = tuple(row.get(f) for f in DEDUPE_KEY_FIELDS)  # ⑤ 组装幂等键
        if key in seen:                                   # ⑥ 见过
            prev_amount = _to_float(seen[key].get("consumption_amount")) or 0.0
            cur_amount = _to_float(row.get("consumption_amount")) or 0.0
            if abs(prev_amount - cur_amount) > 1e-6:      # ⑦ 同键不同金额 = 源数据异常
                key_conflict += 1
            ledger.drop("重复键" if key_conflict == 0 else "重复键(金额不一致)")
            continue                                      # ⑧ 丢掉副本
        seen[key] = row                                   # ⑨ 首次见到，登记
        kept.append(row)
    ledger.close(len(kept))   # 收口：这一步会核对"进 = 出 + 丢"，不平直接抛异常
    return kept


# =====================================================================
# 阶段 3 · 缺失值处理（第二层，含【必改 B】）
# =====================================================================

#: 【必改 B 所在地】缺失品类的补法。可选："未分类"（保留数据）/ "__drop__"（直接丢）
DEFAULT_CATEGORY = "未分类"
DEFAULT_MERCHANT = "未知商户"


def stage_impute(ledger: StageLedger, rows: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """阶段 3：能补的补上，补不了的记账丢掉。

    这里体现一个分析取舍：**维度缺失可以补，度量缺失必须丢**。
    品类缺了可以用"未分类"兜住，因为统计总量不受影响；金额缺了/为负，
    补任何默认值都是编造，只能丢。
    """
    kept: List[Dict[str, Any]] = []
    filled_category = 0
    filled_merchant = 0
    for row in rows:
        amount = _to_float(row.get("consumption_amount"))  # ① 金额先转
        if amount is None:                                # ② 转不动 → 丢
            ledger.drop("金额不可解析")
            continue
        if amount <= 0:                                   # ③ 0 或负数 → 丢（不是真实消费）
            ledger.drop("金额非正")
            continue
        row["consumption_amount"] = amount                # ④ 统一成 float 两位

        category = str(row.get("category_label") or "").strip()
        if not category:                                  # ⑤ 品类空
            if DEFAULT_CATEGORY == "__drop__":
                ledger.drop("缺品类")
                continue
            category = DEFAULT_CATEGORY                   #    补默认值
            filled_category += 1
        row["category_label"] = category

        if not str(row.get("merchant_name") or "").strip():  # ⑥ 商户空 → 补
            row["merchant_name"] = DEFAULT_MERCHANT
            filled_merchant += 1
        kept.append(row)

    if filled_category:
        ledger.fill("补齐品类", filled_category)          # ⑦ 修补也要留痕（不影响守恒，但要能查）
    if filled_merchant:
        ledger.fill("补齐商户", filled_merchant)
    ledger.close(len(kept))   # 收口：这一步会核对"进 = 出 + 丢"，不平直接抛异常
    return kept


# =====================================================================
# 阶段 4 · 字段对齐（第二层）
# =====================================================================

def stage_align(ledger: StageLedger, rows: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """阶段 4：把各源头的"方言"统一成项目口径。

    做四件事：
    1. 城市串 "City, ST" 拆成 city_name_br + state_code_br（后面映射要用）；
    2. 商户名修掉编码残留（\ufffd），否则前端表格里会显示成一堆方块；
    3. 品类统一小写去空格（"Pet Shop" 与 "pet shop" 必须算同一类）；
    4. 日期与时间戳过一遍格式校验，坏的记账丢掉。
    """
    kept: List[Dict[str, Any]] = []
    for row in rows:
        raw_city = str(row.get("city_region") or "").strip()
        match = _CITY_STATE_RE.match(raw_city)            # ① 拆 "City, ST"
        if match:
            row["city_name_br"] = match.group("city").strip()
            row["state_code_br"] = match.group("state").upper()
        else:
            row["city_name_br"] = raw_city                #    拆不开就整串当地名
            row["state_code_br"] = ""

        row["merchant_name"] = _strip_mojibake(row.get("merchant_name"))   # ② 修乱码
        row["category_label"] = str(row.get("category_label") or "").strip().lower()  # ③ 归一

        occurred = _to_date(row.get("occurred_date"))     # ④ 日期校验
        if occurred is None:
            ledger.drop("日期不可解析")
            continue
        row["occurred_date"] = occurred.isoformat()       #    统一成 ISO 文本存库
        row["occurred_dt"] = occurred                     #    另存 date 对象给下一步算

        stamp = _to_datetime(row.get("occurred_at"))      # ⑤ 时间戳可选，坏了不算致命
        row["occurred_at"] = stamp.strftime("%Y-%m-%d %H:%M:%S") if stamp else None

        kept.append(row)
    ledger.close(len(kept))   # 收口：这一步会核对"进 = 出 + 丢"，不平直接抛异常
    return kept


# =====================================================================
# 阶段 5 · 多源融合（第三层：老大自己写核心逻辑）
# =====================================================================

def map_olist_to_grid(
    rows: List[Dict[str, Any]],
    grid_pool: Sequence[GridRef],
) -> List[Dict[str, Any]]:
    """【第三层 · 老大自己写】把 Olist 流水落到成都网格上。

    ------------------------- 契约 -------------------------
    输入 rows
        已经过阶段 1~4 的消费行，每行至少有：
            city_name_br      巴西城市名（如 "sao paulo"）
            state_code_br     巴西州缩写（如 "SP"），可能为空
            consumption_amount  金额（float，已四舍五入两位）
            occurred_date      'YYYY-MM-DD' 文本
    输入 grid_pool
        load_grid_pool() 读出来的成都网格列表（66,720 个），已按 grid_id 排序。
        每个 GridRef 带 lng / lat / pop_count / light_intensity / road_density / poi_count。
    返回
        同一个 list（原地写字段也可以），但**每一行必须多出两个字段**：
            row["grid_id"]      非空字符串，且必须真的存在于 grid_pool 里
            row["geo_mapping"]  取值之一：
                                  "city_stable"   按城市名稳定映射（同城同格，可复现）
                                  "random_in_city" 城内随机散布（同城多格）
                                  "unmapped"      没映射上（后面会被丢弃并记账）

    ------------------------- 三条红线 -------------------------
    1. 不许改 consumption_amount / occurred_date —— 改了就不是原始流水了，
       答辩问"你的数据动过没有"就答不上来。
    2. 不许写 region_code —— 那是中国行政区划码。巴西订单写中国区划码，
       等于在四川地图上伪造消费，这是评审最容易一票否决的点。
    3. 必须可复现 —— 同一个城市每次跑都落同一个/同一批格子。
       别用 random.random() 裸调，用 random.Random(seed) 或 stable_index()。

    ------------------------- 能用的工具 -------------------------
        stable_index(name, n)  上面第一层写好的：同名永远同一个下标
        GridRef 里的字段       可以做业务假设，例如"消费强的城市优先落人口多的格子"

    ------------------------- 该查哪个文档 -------------------------
        - Python 文档 hashlib.md5().hexdigest()（为什么不用 hash()）
        - Python 文档 random.Random(seed) 的可复现性
        - 项目内参考：datasource/region_codes.py 的 normalize_region_name（归一化套路）

    写完之后把 raise 删掉，然后跑：
        python pipeline/cleaning_steps.py --dry-run     # 先看前四阶段的账
        python pipeline/cleaning_steps.py               # 全链路真跑
    """
    raise NotImplementedError(
        "第三层待实现：请实现 map_olist_to_grid（契约见本函数 docstring）。"
        "实现后本脚本才能跑完整链路。"
    )


def stage_fuse(
    ledger: StageLedger,
    rows: List[Dict[str, Any]],
    grid_pool: Sequence[GridRef],
) -> List[Dict[str, Any]]:
    """阶段 5 的外壳（第一层写）：调用第三层，然后把结果按契约体检一遍。

    外壳只做三件事：调用、校验两个必须字段、记 unmapped 的账。
    真正的映射策略在 map_olist_to_grid 里，那里是老大写的地盘。
    """
    mapped = map_olist_to_grid(rows, grid_pool)
    valid_ids = {g.grid_id for g in grid_pool}
    kept: List[Dict[str, Any]] = []
    for row in mapped:
        grid_id = row.get("grid_id")
        if not grid_id:                                   # 没映射上
            ledger.drop("未映射网格")
            continue
        if grid_id not in valid_ids:                      # 映射到了不存在的格子（写错了）
            ledger.drop("网格不存在")
            continue
        row.setdefault("geo_mapping", "unknown")
        kept.append(row)
    ledger.close(len(kept))   # 收口：这一步会核对"进 = 出 + 丢"，不平直接抛异常
    return kept


# =====================================================================
# 阶段 6 · 质量校验（第二层）
# =====================================================================

def stage_validate(
    ledger: StageLedger,
    rows: List[Dict[str, Any]],
    amount_max: float = DEFAULT_AMOUNT_MAX,
    date_min: date = DEFAULT_DATE_MIN,
    date_max: date = DEFAULT_DATE_MAX,
) -> List[Dict[str, Any]]:
    """阶段 6：数值与时间必须站得住，否则不许进宽表。

    这里只做"物理上不可能"的检查（负金额、公元 3000 年下单），
    业务上的异常（比如某地客单价奇高）交给 S6 的异常检测去做，
    清洗阶段别越界 —— 否则你就是在用清洗的口径偷偷改分析结论。
    """
    kept: List[Dict[str, Any]] = []
    for row in rows:
        amount = _to_float(row.get("consumption_amount"))
        if amount is None or amount <= 0:
            ledger.drop("金额非法")
            continue
        if amount > amount_max:                           # ① 离群保护（默认 10 万）
            ledger.drop("金额离群")
            continue
        occurred = _to_date(row.get("occurred_date"))
        if occurred is None:
            ledger.drop("日期非法")
            continue
        if not (date_min <= occurred <= date_max):        # ② 时间窗保护
            ledger.drop("日期越界")
            continue
        kept.append(row)
    ledger.close(len(kept))   # 收口：这一步会核对"进 = 出 + 丢"，不平直接抛异常
    return kept


# =====================================================================
# 阶段 7 · 结果输出（第二层）
# =====================================================================

def stage_output(
    ledger: StageLedger,
    rows: List[Dict[str, Any]],
    grid_pool: Sequence[GridRef],
    batch_identifier: str = "",
) -> List[Tuple]:
    """阶段 7：把逐条流水聚合成"一格一行"的宽表记录。

    为什么在这里聚合而不是让前端 GROUP BY：
    11 万行流水在桌面 SQLite 上 group by 一次约 40ms，加上四表 join 会到几百毫秒，
    而且每次切图都重算。预计算成 6.6 万行的宽表后，前端一条 SELECT 就够。
    这也是 S3 存在的意义：把"算"的成本放在离线，把"看"的速度留给交互。
    """
    index: Dict[str, GridRef] = {g.grid_id: g for g in grid_pool}
    agg: Dict[str, Dict[str, Any]] = {}                   # ① grid_id → 累加器
    for row in rows:
        grid_id = row["grid_id"]
        slot = agg.get(grid_id)
        if slot is None:
            ref = index.get(grid_id)
            slot = {
                "total": 0.0,
                "olist": 0.0,
                "count": 0,
                "ref": ref,
            }
            agg[grid_id] = slot
        amount = float(row.get("consumption_amount") or 0.0)
        slot["total"] += amount                            # ② 累加金额
        if str(row.get("source_kind") or "olist") == "olist":
            slot["olist"] += amount                        # ③ 单独记 Olist 部分（口径可切）
        slot["count"] += 1                                 # ④ 订单数

    now_text = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    out: List[Tuple] = []
    for grid_id, slot in agg.items():                      # ⑤ 组装成 executemany 的元组
        ref = slot["ref"]
        count = slot["count"]
        total = round(slot["total"], 2)
        out.append((
            grid_id,                                       # grid_id
            "成都市",                                       # city_name
            total,                                          # total_consumption
            round(slot["olist"], 2),                        # olist_consumption
            count,                                          # order_count
            round(total / count, 2) if count else 0.0,      # avg_ticket
            ref.poi_count if ref else None,                 # poi_count
            ref.pop_count if ref else None,                 # pop_count
            ref.light_intensity if ref else None,           # light_intensity
            ref.road_density if ref else None,              # road_density
            ref.area_km2 if ref else None,                  # area_km2
            batch_identifier,                               # batch_identifier
            now_text,                                       # updated_at
        ))
    # 输出阶段不丢行：进来的流水行全部聚进宽表，守恒体现在"行数→网格数"的转换说明里
    ledger.rows_out = len(rows)
    return out


# =====================================================================
# 读写库（第一层）
# =====================================================================

WIDE_INSERT_SQL = """
INSERT INTO grid_consumption_wide (
    grid_id, city_name, total_consumption, olist_consumption, order_count, avg_ticket,
    poi_count, pop_count, light_intensity, road_density, area_km2, batch_identifier, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(grid_id) DO UPDATE SET
    city_name         = excluded.city_name,
    total_consumption = excluded.total_consumption,
    olist_consumption = excluded.olist_consumption,
    order_count       = excluded.order_count,
    avg_ticket        = excluded.avg_ticket,
    poi_count         = excluded.poi_count,
    pop_count         = excluded.pop_count,
    light_intensity   = excluded.light_intensity,
    road_density      = excluded.road_density,
    area_km2          = excluded.area_km2,
    batch_identifier  = excluded.batch_identifier,
    updated_at        = excluded.updated_at
"""


def read_source_rows(
    conn: sqlite3.Connection,
    batch_identifier: Optional[str] = None,
    limit: Optional[int] = None,
    source_kind: str = "olist",
) -> List[Dict[str, Any]]:
    """从 consumption_record 读原始流水。默认只读 Olist，避免把本地 5 条真流水混进来重算。"""
    sql = (
        "SELECT id, external_id, consumption_amount, occurred_date, occurred_at, "
        "merchant_name, category_label, city_region, source_kind, region_profile "
        "FROM consumption_record WHERE source_kind = ?"
    )
    params: List[Any] = [source_kind]
    if batch_identifier:
        sql += " AND batch_identifier = ?"
        params.append(batch_identifier)
    sql += " ORDER BY id"
    if limit:
        sql += " LIMIT ?"
        params.append(int(limit))
    cur = conn.execute(sql, params)
    columns = [d[0] for d in cur.description]
    return [dict(zip(columns, row)) for row in cur.fetchall()]


def write_wide_rows(conn: sqlite3.Connection, tuples: Sequence[Tuple]) -> int:
    """批量写宽表。executemany 一次事务提交，6 万级写入是毫秒级；
    逐行 commit 会慢两个数量级 —— 这是 S2-1d 实测踩过的坑，这里直接沿用结论。"""
    if not tuples:
        return 0
    conn.executemany(WIDE_INSERT_SQL, tuples)
    conn.commit()
    return len(tuples)


def log_batch(conn: sqlite3.Connection, ledger_dict: Dict[str, Any], message: str = "") -> None:
    """把总账落进 cleaning_batch_log，答辩时"这个数怎么来的"有据可查。"""
    conn.execute(
        "INSERT INTO cleaning_batch_log (batch_identifier, source_kind, rows_read, rows_written, "
        "rows_dropped, drop_reasons_json, stage_timings_json, elapsed_ms, message, created_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            ledger_dict.get("batch_identifier", ""),
            "olist",
            ledger_dict.get("input_rows", 0),
            ledger_dict.get("output_rows", 0),
            ledger_dict.get("dropped_rows", 0),
            json.dumps(ledger_dict.get("drop_reasons", {}), ensure_ascii=False),
            json.dumps(ledger_dict.get("stages", []), ensure_ascii=False),
            int(ledger_dict.get("elapsed_ms", 0)),
            message,
            datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        ),
    )
    conn.commit()


# =====================================================================
# 主流程（第一层）
# =====================================================================

def run_cleaning(
    conn: sqlite3.Connection,
    batch_identifier: Optional[str] = None,
    limit: Optional[int] = None,
    city_name: str = "成都市",
    dry_run: bool = False,
    amount_max: float = DEFAULT_AMOUNT_MAX,
    verbose: bool = True,
) -> Dict[str, Any]:
    """七阶段主流程。返回账本字典（可直接 json 化落库/传给前端）。"""
    started = time.perf_counter()
    rows = read_source_rows(conn, batch_identifier=batch_identifier, limit=limit)
    actual_batch = batch_identifier or (rows[0].get("batch_identifier") if rows else "")
    ledger = RunLedger(input_rows=len(rows), batch_identifier=str(actual_batch or ""))
    if verbose:
        print(f"\n{'=' * 62}\nS3 清洗流水线 · 批次 {actual_batch or '(全部)'} · 读入 {len(rows)} 行\n{'=' * 62}")

    def step(stage_name: str, fn, current: List[Dict[str, Any]], *args):
        stage_ledger = StageLedger(stage=stage_name, rows_in=len(current))
        t0 = time.perf_counter()
        result = fn(stage_ledger, current, *args)
        stage_ledger.elapsed_ms = (time.perf_counter() - t0) * 1000.0
        ledger.merge_stage(stage_ledger)
        if verbose:
            idx = STAGE_SEQUENCE.index(stage_name) + 1
            print(
                f"[{idx}/7] {STAGE_LABELS[stage_name]:<6} 进 {stage_ledger.rows_in:>7} "
                f"出 {stage_ledger.rows_out:>7} 丢 {stage_ledger.dropped:>5} "
                f"{stage_ledger.elapsed_ms:>7.1f} ms"
            )
            if stage_ledger.drops:
                detail = "，".join(f"{k}×{v}" for k, v in stage_ledger.drops.items())
                print(f"       └─ 丢弃明细：{detail}")
        return result

    current = step("ingest", stage_ingest, rows)
    current = step("deduplicate", stage_deduplicate, current)
    current = step("impute", stage_impute, current)
    current = step("align", stage_align, current)

    if dry_run:
        # dry-run 停在 fuse 之前：前四阶段不需要第三层实现也能验证账本
        ledger_dict = ledger.finish(output_rows=len(current))
        if verbose:
            print(f"\n[dry-run] 前四阶段完成，跳过 融合/校验/输出（第三层未实现）")
            print(f"账本核对：读入 {ledger_dict['input_rows']} = 当前 {len(current)} + 丢弃 {ledger_dict['dropped_rows']}")
        return ledger_dict

    grid_pool = load_grid_pool(conn, city_name=city_name)
    if verbose:
        print(f"       └─ 网格池：{city_name} {len(grid_pool)} 格")
    current = step("fuse", stage_fuse, current, grid_pool)
    current = step("validate", stage_validate, current, amount_max)
    flow_rows = len(current)          # 进输出阶段的**流水行数**，这才是账本守恒的口径
    tuples = step("output", stage_output, current, grid_pool, str(actual_batch or ""))
    written = write_wide_rows(conn, tuples)            # 写宽表：返回的是**网格数**，不是流水数

    # 注意口径：账本守恒算的是"流水行"，不是"网格数"。
    # 112,101 行流水可能只落到 800 个格子里，两个数字都要报，但不能混在一个等式里。
    ledger_dict = ledger.finish(output_rows=flow_rows)
    ledger_dict["grids_written"] = written
    log_batch(conn, ledger_dict, message=f"clean {actual_batch}")
    ledger_dict["elapsed_ms"] = round((time.perf_counter() - started) * 1000.0, 1)
    if verbose:
        print(
            f"\n账本核对：读入 {ledger_dict['input_rows']} = 写出 {ledger_dict['output_rows']} "
            f"+ 丢弃 {ledger_dict['dropped_rows']}  → "
            f"{'✅ 守恒' if ledger_dict['input_rows'] == ledger_dict['output_rows'] + ledger_dict['dropped_rows'] else '❌ 不平'}"
        )
        print(f"聚合结果：{written} 个网格有消费（流水 {flow_rows} 行）")
        print(f"总耗时 {ledger_dict['elapsed_ms']} ms")
    return ledger_dict


# =====================================================================
# 命令行（第一层）
# =====================================================================

def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="S3 七阶段清洗与融合（Olist 流水 → 网格宽表）")
    parser.add_argument("--db", default=str(DEFAULT_DB_PATH), help="SQLite 数据库路径")
    parser.add_argument("--batch", default=None, help="只处理某个批次（默认全部 olist 行）")
    parser.add_argument("--city", default="成都市", help="网格池所属城市")
    parser.add_argument("--limit", type=int, default=None, help="只处理前 N 行（调试用）")
    parser.add_argument("--amount-max", type=float, default=DEFAULT_AMOUNT_MAX, help="金额离群上限")
    parser.add_argument("--dry-run", action="store_true", help="只跑前四阶段，不映射不写库")
    parser.add_argument("--report", default=None, help="把账本写成 JSON 文件")
    args = parser.parse_args(argv)

    conn = sqlite3.connect(args.db)
    try:
        ledger_dict = run_cleaning(
            conn,
            batch_identifier=args.batch,
            limit=args.limit,
            city_name=args.city,
            dry_run=args.dry_run,
            amount_max=args.amount_max,
        )
    except LedgerError as exc:
        print(f"[FAIL] 账本不平，已中止：{exc}", file=sys.stderr)
        return 2
    finally:
        conn.close()

    if args.report:
        Path(args.report).write_text(json.dumps(ledger_dict, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"账本已写入 {args.report}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
