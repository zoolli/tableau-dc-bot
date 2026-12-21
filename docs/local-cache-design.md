# 本地備份與查詢優化設計

狀態：第一階段（方案 B）已實作（2026-12-17）；第二階段（方案 C）未實作
日期：2026-12-17（行號於 2026-12-21 以 ruff format 後的 `bot.py` 重新校對）
範圍：`bot.py` 之 Tableau 資料取得與快取路徑

---

## 1. 背景與現況

### 1.1 現有流程

```
使用者在 Discord 提問（@bot）
  → ai_plan_query：LLM 產生查詢 spec（欄位白名單驗證，bot.py L1014）
  → _fetch_ai_query_raw（vizql-data-service 原始資料查詢，不走 view CSV）
  備援：parse_natural_language_request（L654）
  → send_table_to_channel / send_view_to_channel
  → fetch_tableau_view_csv / fetch_tableau_view_image
  → 命中本地快取 → 直接回傳（不登入）
  → 未命中：TSC.Server.auth.sign_in() → server.views.populate_csv()
  → 格式化為表格回覆（附資料時間戳）
```

### 1.2 已存在的本地快取

`bot.py` L48–L178 已實作 SQLite 快取，但定位是「快取」而非「資料庫」：

| 項目     | 現況                                                               | 位置                   |
| -------- | ------------------------------------------------------------------ | ---------------------- |
| 檔案     | `tableau_cache.db`（已列入 `.gitignore`）                          | L51                    |
| 表       | `view_cache(cache_key PK, view_name, rows_json, updated_at)`       | L99                    |
| Key 結構 | `target \| filters(JSON) \| date`                                  | `_make_cache_key` L115 |
| 值       | 整份 CSV 序列化為單一 JSON blob                                    | L174                   |
| 過期     | 歷史日期永不過期；today 分區 300 秒                                | L138, L52              |
| 觸發     | 查詢時寫入 + 背景同步 `_sync_live_partitions`（L507）每 300 秒重刷 | L362, L426             |
| 查詢能力 | 只能以完整 key 取回整份                                            | L124                   |

同 DB 另有 `hourly_snapshot` 表（L570，見 §5.4）：每小時依 `SNAPSHOT_AGENTS` 抓各總代理的 Overall
數值存成列式快照，供後續分析；與 `view_cache` 共用 `_cache_transaction()`。

### 1.3 主要痛點

1. **每次查詢都要登入 Tableau + 下載整份 CSV**，延遲高。（本地命中時已免除，但未命中仍要登入）
2. **blob 結構無法被 SQL 查詢**：無法回答「0068 最近 7 天的 RTP」，因為資料不可按欄位索引。
3. **跨日期查詢成本線性放大**：`fetch_tableau_view_csv` 的 `dates` 分支（L309–385）對每個缺漏日期都要打一次 Tableau。
4. **無排程**：若整天無人查詢，本地就沒有當日資料；隔天首次查詢仍需完整下載。
   （第一階段已緩解：背景同步只會重刷**已在快取中**的 live 分區，仍不會主動建立新分區。）
5. **回覆不帶資料時間戳**，使用者無法判斷數字新舊。（第一階段已解決，見 §6）

---

## 2. 目標與非目標

### 目標

- G1：查詢延遲顯著下降（本地命中時不需 Tableau 登入）。
- G2：資料可被結構化查詢（跨日期、跨 gameID、跨總代理）。
- G3：有明確的同步節奏與資料新鮮度，回覆可顯示「資料截至 HH:MM」。
- G4：Tableau Server 短暫不可用時，歷史資料仍可查詢。

### 非目標

- 不自行儲存 Tableau 計算邏輯；本地僅為**快照副本**，權威來源仍是 Tableau。
- 不處理圖片（`fetch_tableau_view_image`）的本地化 — 圖片無查詢價值，維持現行即時取得。
- 不引入外部資料庫（PostgreSQL 等），沿用 SQLite。

---

## 3. 方案比較

|            | A. 維持現狀           | B. 輕量改（保留 blob + 加排程） | C. 完整正規化（建議）                 |
| ---------- | --------------------- | ------------------------------- | ------------------------------------- |
| 本地備份   | 已有                  | 已有                            | 已有                                  |
| 增量更新   | ❌                    | ✅ today 分區定期重刷           | ✅ 分區 + 欄位級 upsert               |
| 跨日期查詢 | 每日一次 Tableau 往返 | 每日一次 Tableau 往返           | 本地 SQL 一次完成                     |
| 按欄位查詢 | ❌                    | ❌                              | ✅ index                              |
| 回覆時間戳 | ❌                    | ✅                              | ✅                                    |
| 改動量     | —                     | 小（約 +80 行）                 | 中（約 +250 行，含 schema migration） |
| 風險       | —                     | 低                              | 中（需 migration 與欄位映射）         |
| 資料量     | 低                    | 低～中                          | 中（需保留策略）                      |

**建議**：先做 B（一週內可完成、立即改善），再依實際查詢需求推進到 C。本文件以 C 為目標架構，B 作為第一階段。

---

## 4. 建議架構

### 4.1 分區（Partition）概念

以 `(view_id, date)` 為一個分區。核心規則：

- **歷史分區 immutable**：`date < today` 的分區抓過一次就不再更新（Tableau 歷史資料不會回溯修改）。
- **today 分區 mutable**：需定期重刷，因為數字會隨時間變動。
- 這與現行 TTL 邏輯（L138：`is_today` 才過期）語意一致，只是把「被動過期」改為「主動同步」。

### 4.2 讀寫路徑（read-through）

```
查詢
 ├─ 1. 查本地分區
 │     ├─ 命中且新鮮 → 直接回傳（快路徑，~10ms）
 │     └─ 未命中 / today 過期 → 進入 2
 ├─ 2. Tableau 拉取（複用現有 fetch 邏輯）
 ├─ 3. 寫入本地（upsert）
 └─ 4. 回傳 + 附帶 synced_at 時間戳
```

同步排程（背景）只負責**維持 today 分區新鮮**，與查詢路徑互不阻塞，共用 `_TABLEAU_LOCK` 避免重複登入。

### 4.3 同步時機

| 分區                                | 策略                                   | 頻率建議                                        |
| ----------------------------------- | -------------------------------------- | ----------------------------------------------- |
| 歷史（`date < today`）              | 懶載入（lazy），查詢時抓一次後永不更新 | 無                                              |
| today                               | 排程主動重刷                           | 每 5 分鐘（沿用現行 `TODAY_CACHE_TTL_SECONDS`） |
| 無日期維度的 view（如 `!rtp` 預設） | 視同 today 分區                        | 每 5 分鐘                                       |

排程實作候選（需擇一，目前 `requirements.txt` 無 scheduler）：

1. `asyncio.create_task` + `await asyncio.sleep()` 週期迴圈（**已採用**，零新依賴，可共用 `_TABLEAU_LOCK`）
2. `APScheduler`（新依賴，功能完整但過重）
3. 外部 `cron` 呼叫 `python bot.py --once --table`（與 Discord 解耦，但失去進程內鎖）

---

## 5. Schema 設計

### 5.1 第一階段（方案 B）：擴充 `view_cache`

不動既有欄位，只新增三個可重組查詢參數的欄位：

```sql
-- 新增欄位（migration 以 PRAGMA table_info 判斷，可重複執行）
ALTER TABLE view_cache ADD COLUMN target         TEXT NOT NULL DEFAULT '';  -- view_id 或 view 名稱
ALTER TABLE view_cache ADD COLUMN filters_json   TEXT NOT NULL DEFAULT '';  -- 篩選條件 JSON
ALTER TABLE view_cache ADD COLUMN partition_date TEXT NOT NULL DEFAULT '';  -- MM/DD/YYYY；空字串 = 無日期維度
```

**為何不存 `is_today` 欄位**：原稿規劃加 `is_today` 標記，但該值在寫入當下計算後就不再更新 —
隔天該列仍會是 `1`，背景同步會持續重抓已定案的歷史分區（規格內建的失效缺陷）。
改以 `partition_date` 推導即可，單一事實來源、無需維護：

```sql
-- 背景同步的 live 分區 = today + 無日期維度
SELECT target, filters_json, partition_date FROM view_cache
WHERE partition_date = ?/* today MM/DD/YYYY */ OR partition_date = '';
```

同理，**不新增 `synced_at` 文字欄位**：顯示用的資料時間戳直接由既有 `updated_at`（epoch）
轉換而得，避免同一個時間有兩份可能不一致的表示。

**連線**：統一走 `_cache_transaction()`，`sqlite3.connect(timeout=30)`
（Python 的 `timeout` 即 busy timeout，等同 `PRAGMA busy_timeout`），
`with conn` 負責 commit / rollback，`finally` 關閉連線。
`_init_cache_db()` 以 `_CACHE_DB_READY` 標記避免每次讀寫都重跑 migration。

### 5.2 第二階段（方案 C）：正規化

因為各 view 欄位不同，採「每 view 一張表 + 共用中繼資料」而非單一萬用表（萬用表會失去型別與 index 效益）。

```sql
-- 中繼資料：同步狀態與新鮮度
CREATE TABLE IF NOT EXISTS sync_state (
    view_id       TEXT NOT NULL,
    partition_date TEXT NOT NULL,      -- 'YYYY-MM-DD'；無日期維度時用 'N/A'
    filters_hash  TEXT NOT NULL,       -- 對應現行 cache_key 的 filter 部分
    synced_at     REAL NOT NULL,
    row_count     INTEGER NOT NULL,
    PRIMARY KEY (view_id, partition_date, filters_hash)
);

-- 範例：RTP / Overall view（view_id 701ba066-...）
CREATE TABLE IF NOT EXISTS fact_overall (
    view_id        TEXT NOT NULL,
    partition_date TEXT NOT NULL,
    gameID         TEXT,
    agent          TEXT,               -- 總代理
    metric_name    TEXT,               -- 欄位名（RTP/營收/Round/人數/押注）
    metric_value   TEXT,               -- Tableau CSV 全為字串，保留原值
    raw_json       TEXT,               -- 原始列，供欄位映射變更時回溯
    PRIMARY KEY (view_id, partition_date, gameID, agent, metric_name)
);
CREATE INDEX IF NOT EXISTS idx_overall_game_date
    ON fact_overall (gameID, partition_date);
```

**欄位映射風險**：Tableau 欄位名可能變動（現行 date filter 已硬編碼為 `"時間_"`，L352）。因此每張 `fact_*` 都保留 `raw_json` 原始列，映射失敗時可降級回第一階段的 blob 查詢路徑，避免資料寫不進去。

### 5.3 資料量與保留策略

- 估算：`分區數 × 列數`。以 5 個 view、每日 1 個分區、平均 500 列計，一年約 91 萬列，SQLite 可輕易承載（< 500MB，含 `raw_json`）。
- 保留：歷史分區建議保留 365 天，超出者排程清理；today 分區不清理。
- 備份：`sqlite3 tableau_cache.db ".backup backup/tableau_cache-$(date +%F).db"` 排程每日執行（此檔已 gitignore，需另設定備份位置）。

### 5.4 附屬：每小時快照表 `hourly_snapshot`

與 `view_cache` 同一 DB，由 `_hourly_snapshot_loop`（L642）依 `HOURLY_SNAPSHOT_INTERVAL_SECONDS`
（預設 3600）執行 `_take_hourly_snapshot`（L610）：

```sql
CREATE TABLE IF NOT EXISTS hourly_snapshot (
    snapshot_at REAL NOT NULL,          -- epoch
    snapshot_time TEXT NOT NULL,        -- 'YYYY-MM-DD HH:MM:SS'
    date_str TEXT NOT NULL,             -- MM/DD/YYYY
    master_agent TEXT NOT NULL DEFAULT '',
    game_id TEXT NOT NULL DEFAULT '',   -- 現階段固定空字串
    measure_name TEXT NOT NULL,         -- Measure Names（RTP/營收/…）
    measure_value TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_hourly_snapshot
    ON hourly_snapshot(date_str, master_agent, game_id, snapshot_at);
```

- 抓取範圍：`SNAPSHOT_VIEW_ID`（預設 Overall）× `SNAPSHOT_AGENTS`（預設 `,xinstar`），走 `dates=[today]`
  分區，因此與 `view_cache` 共用快取與 `_TABLEAU_LOCK`。
- **尚未做保留策略**：每小時 × 每代理都會插入新列，無清理機制，屬 §7 磁碟成長風險的已知缺口。

---

## 6. 回覆格式變更

```
📊 Tableau 資料表：Overall
資料截至：2026/12/17 14:05（本地快照）
<表格>
```

- 本地命中 → 顯示 `synced_at`。
- 剛從 Tableau 拉取 → 顯示當下時間並標註「即時」。
- Tableau 失敗但有歷史快照 → 顯示舊時間戳並標註「⚠️ 非即時」。

這是本設計**最重要的一條規則**：時間戳必須永遠存在，否則本地副本漂移會直接變成可信度問題。

---

## 7. 風險與對策

| 風險                                              | 影響                 | 對策                                                                |
| ------------------------------------------------- | -------------------- | ------------------------------------------------------------------- |
| 本地與 Tableau 數字不一致                         | 使用者質疑           | 強制回覆帶時間戳（§6）；today 分區 5 分鐘重刷                       |
| Tableau 欄位更名                                  | 寫入失敗、查詢空     | 保留 `raw_json`；欄位映射以 env/config 可調；映射失敗降級 blob 路徑 |
| 硬編碼 filter 欄位（`時間_`、`gameID`、`總代理`） | view 改版即失效      | 集中為常數區塊，便於修改                                            |
| SQLite 同時寫入                                   | `database is locked` | 沿用 `_TABLEAU_LOCK`；`PRAGMA busy_timeout=5000`；寫入使用單一連線  |
| 磁碟持續成長                                      | 環境異常             | 保留策略 + 每日備份保留 7 份                                        |
| 排程與查詢重複打 Tableau                          | 浪費、可能觸發限流   | 共用 `_TABLEAU_LOCK`；today 分區寫入前檢查 `synced_at`              |
| 圖片路徑不受影響                                  | —                    | `fetch_tableau_view_image` 不改                                     |
| `hourly_snapshot` 無保留策略（§5.4）              | 磁碟持續成長         | 訂保留天數後排程清理，或併入第二階段保留策略                        |
| AI 原始資料查詢（`_fetch_ai_query_raw`）不經快取  | 每次都打 Tableau     | 屬方案 C 範圍：正規化後改走本地 SQL                                 |

---

## 8. 分階段實作

### 第一階段（方案 B）— 已完成 ✅（2026-12-17）

1. ✅ `view_cache` 新增 `target` / `filters_json` / `partition_date` 欄位 + 幂等 migration。
2. ✅ 寫入時填入三欄（`_save_cached_rows`），供背景同步重組參數。
3. ✅ `on_ready` 啟動背景同步任務 `_live_partition_sync_loop`，預設每 300 秒重刷 live 分區
   （間隔可用環境變數 `TODAY_SYNC_INTERVAL_SECONDS` 調整；`--once` 模式不啟動）。
4. ✅ 回覆輸出資料時間戳（`_format_freshness`），依新鮮度分三種標籤：
   `即時` / `本地快照，背景同步中` / `歷史資料，已定案`。
5. ✅ 統一連線 helper `_cache_transaction()`（`timeout=30` + commit/rollback/close）。

驗收：

- [x] 背景同步只重刷 `partition_date = today` 與空值分區，歷史分區被排除
- [x] 單一分區同步失敗會記錄錯誤且不中斷其他分區
- [x] today 分區超過 TTL 會過期、歷史分區 90 天後仍命中
- [x] 舊版 schema（缺新欄位）可升級且保留既有資料
- [x] 每則表格回覆都含資料時間戳（查無資料時不輸出）
- [x] UUID target 走 `view_id`、非 UUID 走 `view_name`

尚未驗證（需真實 Tableau / Discord 環境）：

- [ ] 無人查詢時 `updated_at` 仍會更新（需實際跑一次長駐 bot）
- [ ] 連續兩次查詢 today 分區，第二次不打 Tableau

驗證腳本：25 項斷言全過（schema migration、TTL、同步挑選、時間戳標籤）。

### 第二階段（方案 C）— 預估 1～2 天

1. `sync_state` 與第一張 `fact_*`（建議先做 Overall，欄位最穩定）。
2. CSV 解析改為欄位導向（讀取 header 列對應欄位名）。
3. 查詢路徑改為 SQL（先支援 `gameID` + `日期區間`）。
4. 保留策略與備份排程。
5. 其餘 view 逐一分區接入（日告警、小時告警、數值追蹤、遊戲大排表）。

驗收：

- [ ] 「0068 最近 7 天」一次 SQL 完成，無 Tableau 往返
- [ ] 欄位更名時寫入失敗會記錄錯誤並降級，不中斷 bot
- [ ] 磁碟占用在保留策略下穩定

---

## 9. 待確認事項

1. **同步頻率**：5 分鐘是否符合業務需求？（告警類 view 可能需要 1 分鐘）
2. **保留天數**：歷史資料保留多久？（建議 365 天）
3. **方案 C 的 view 優先順序**：是否由 Overall 開始？
4. ~~**排程實作方式**~~：已決定採進程内迴圈（`asyncio.create_task`，可共用 `_TABLEAU_LOCK`）。
5. **第二階段是否必要**：若實際查詢多為單日單一 view，方案 B 可能已足夠。
6. **`hourly_snapshot` 保留天數**：每小時 × 每代理一列且無清理（§5.4），建議比照歷史分區訂 365 天。
