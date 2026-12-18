-- =====================================================================
-- schema_v7.sql · S3 产物表：网格消费宽表（S4 大屏的唯一数据源）
--
-- 这张表存在的理由：S4 的图表要"点区县联动、hover 显示五项指标"，
-- 如果前端每次打开都去 join 四张表（consumption_record × grid_metrics ×
-- poi_merchant × region_consumption_yearly），一次查询要扫 11 万行 + 6.6 万行，
-- 桌面端会明显卡顿。所以在 S3 把结果**预计算**成一张宽表：
-- 一行 = 一个 1km 网格，所有指标already算好，前端一条 SELECT 就能画图。
--
-- 口径红线（答辩会被问）：
--   total_consumption  = 该网格全部流水金额（含映射进来的 Olist）
--   olist_consumption  = 其中来自 Olist 的部分（**映射得来的，不是真实地理位置**）
--   两个字段分开存，前端才能切"只看真实本地流水"，评审问"你是不是把巴西订单
--   当成都消费"时，能当场指着这两个字段说：数据是分列存的，从没混算成一个数。
-- =====================================================================

CREATE TABLE IF NOT EXISTS grid_consumption_wide (
    grid_id             TEXT PRIMARY KEY,          -- 对应 grid_metrics.grid_id（1km 网格）
    city_name           TEXT,                      -- 城市名（目前只有成都市）
    total_consumption   REAL    DEFAULT 0,         -- 该网格消费总额（元）
    olist_consumption   REAL    DEFAULT 0,         -- 其中来自 Olist 的部分（映射值）
    order_count         INTEGER DEFAULT 0,         -- 订单（流水）条数
    avg_ticket          REAL    DEFAULT 0,         -- 客单价 = total_consumption / order_count
    poi_count           INTEGER,                   -- 冗余自 grid_metrics.poi_count_amap，省一次 join
    pop_count           INTEGER,                   -- 冗余自 grid_metrics.pop_count（人口分母）
    light_intensity     REAL,                      -- 冗余自 grid_metrics.light_intensity（经济活力）
    road_density        REAL,                      -- 冗余自 grid_metrics.road_density（可达性）
    area_km2            REAL,                      -- 网格实际面积（度→米的换算不是整数）
    batch_identifier    TEXT,                      -- 哪次清洗批次写进来的（可追溯）
    updated_at          TEXT
);

-- 前端最常按"消费额倒序取前 N 个热点格"来画热力，这个索引必须有
CREATE INDEX IF NOT EXISTS idx_gcw_total   ON grid_consumption_wide(total_consumption DESC);
CREATE INDEX IF NOT EXISTS idx_gcw_city    ON grid_consumption_wide(city_name);
CREATE INDEX IF NOT EXISTS idx_gcw_orders  ON grid_consumption_wide(order_count DESC);


-- =====================================================================
-- 清洗批次账本：一次 run_cleaning 一行
-- 与 grid_consumption_wide 的关系：宽表是"结果快照"，这张表是"当时怎么算出来的"。
-- 答辩时被问"这个数是怎么来的"，答案就在这一行里（读了多少、丢了多少、为什么丢）。
-- =====================================================================
CREATE TABLE IF NOT EXISTS cleaning_batch_log (
    log_id              INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_identifier    TEXT NOT NULL,
    source_kind         TEXT,                      -- 本次清洗的数据源（olist / retail）
    rows_read           INTEGER,                   -- 从 consumption_record 读了多少行
    rows_written        INTEGER,                   -- 写进宽表的网格数
    rows_dropped        INTEGER,                   -- 被丢弃的流水行数
    drop_reasons_json   TEXT,                      -- {"缺金额": 12, "重复键": 30, ...}
    stage_timings_json  TEXT,                      -- 每阶段耗时与进出账，逐阶段可复盘
    elapsed_ms          INTEGER,
    message             TEXT,
    created_at          TEXT
);

CREATE INDEX IF NOT EXISTS idx_cbl_batch ON cleaning_batch_log(batch_identifier);
