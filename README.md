# tableau-dc-bot

將 Tableau 報表資料送進 Discord 的機器人：自然語言查詢（Gemini / OpenCode / LocModel）、原始資料分析、本地 SQLite 快取與背景同步。

## 功能

- **AI 查詢**：在 Discord `@bot` 提問，由 LLM 產生查詢 spec（欄位白名單驗證後才執行），查詢 cg 站點 `*Data` 原始資料，回傳表格 + CSV 附件。
- **表格 / 圖片**：`!tableau [view名稱]` 圖片、`!push [view名稱]` 推到預設頻道、`!rtp [gameID]` 查 RTP。
- **比較與排行**：`agents_compare`（各總代理比較）、`game_ranking`（單代理遊戲輸贏排行），由 AI 意圖解析分派。
- **本地快取**：`tableau_cache.db`（SQLite）快取 view CSV；歷史分區抓過不再更新，today 分區每 5 分鐘背景重刷（`_live_partition_sync_loop`）。
- **每小時快照**：`hourly_snapshot` 表定期記錄各總代理的 Overall 數值（`_hourly_snapshot_loop`）。
- **資料時間戳**：每則表格回覆都附「資料截至：…（即時 / 本地快照，背景同步中 / 歷史資料，已定案）」。
- **產影片**：`!video 描述`（需擁有者核准，呼叫 `gen_video.py`）。

設計細節見 [docs/local-cache-design.md](docs/local-cache-design.md)。

## 安裝

```bash
python3 -m venv venv
venv/bin/pip install -r requirements.txt

npm install          # Prettier（Markdown/JSON 格式化）
```

## 環境變數

複製 `.env.example` 為 `.env` 並填入值：

| 變數                                         | 說明                                                                        |
| -------------------------------------------- | --------------------------------------------------------------------------- |
| `DISCORD_BOT_TOKEN`                          | Discord bot token（必要）                                                   |
| `DISCORD_CHANNEL_ID`                         | 預設推送頻道（`!push` / `--once` 用）                                       |
| `OWNER_DISCORD_ID`                           | 擁有者 ID；未設定時寫入/產影片功能停用（可用 `!myid` 查詢）                 |
| `TABLEAU_SERVER_URL`                         | Tableau Server/Cloud 網址（必要）                                           |
| `TABLEAU_TOKEN_NAME` / `TABLEAU_TOKEN_VALUE` | PAT 認證（與 `TABLEAU_USERNAME`/`TABLEAU_PASSWORD` 二擇一）                 |
| `TABLEAU_SITE_ID`                            | 站台 ID，預設空字串                                                         |
| `GEMINI_API_KEY`                             | Google Gemini API key（意圖解析備援路徑）                                   |
| `AI_PROVIDER`                                | 主 AI provider：`gemini`（預設）/ `opencode` / `locmodel`，失敗自動換下一個 |
| `OPENCODE_API_KEY` / `OPENCODE_MODEL`        | OpenCode Zen API（可選）                                                    |
| `LOCMODEL_URL` / `LOCMODEL_MODEL`            | 本地 OpenAI 相容 API（可選）                                                |
| `SEND_ON_READY`                              | `true` 時啟動即自動發送一次預設 view                                        |
| `TODAY_SYNC_INTERVAL_SECONDS`                | today 分區背景同步間隔，預設 `300`                                          |
| `HOURLY_SNAPSHOT_INTERVAL_SECONDS`           | 每小時快照間隔，預設 `3600`                                                 |
| `SNAPSHOT_AGENTS`                            | 快照要抓的總代理（逗號分隔，空字串=全部），預設 `,xinstar`                  |
| `SNAPSHOT_VIEW_ID`                           | 快照使用的 view_id，預設 Overall view                                       |

## 執行

```bash
venv/bin/python bot.py                    # 長駐 bot（背景同步 + 每小時快照）
venv/bin/python bot.py --once             # 發送一次後結束
venv/bin/python bot.py --once --table     # 以文字表格發送（不傳圖片）
venv/bin/python bot.py --view "Overall: 整體" --filter gameID=0068
```

Discord 指令：`!myid`、`!tableau [view]`、`!push [view]`、`!rtp [gameID]`、`!video [描述]`。

## 開發：格式化與 lint

| 工具     | 用途                 | 指令                                              |
| -------- | -------------------- | ------------------------------------------------- |
| Prettier | Markdown / JSON      | `npm run format`（檢查：`npm run format:check`）  |
| Ruff     | Python 格式化 + lint | `venv/bin/ruff format .`、`venv/bin/ruff check .` |

Ruff 設定在 `ruff.toml`（line-length 100、啟用 import 排序）。提交前請先跑過兩個格式化指令。

## 檔案結構

```
bot.py                      # 主程式（Discord bot、Tableau 存取、快取、背景任務）
gen_video.py                # LocModel 產影片子程式
tableau_cache.db            # 本地 SQLite（已 gitignore）
docs/local-cache-design.md  # 本地備份與查詢優化設計文件
list_*.py / *_check.py / …  # 一次性探索與除錯腳本
```
