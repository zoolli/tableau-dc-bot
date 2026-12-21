import argparse
import asyncio
import csv
import io
import json
import logging
import os
import re
import sqlite3
import sys
import time
from contextlib import contextmanager
from datetime import datetime
from typing import Any, Dict, Iterator, List, NamedTuple, Optional, Tuple, Union

import aiohttp
import discord
import requests
import tableauserverclient as TSC
from discord.ext import commands
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("tableau-dc-bot")


def _ssl_connector():
    """aiohttp connector using certifi CA bundle.

    Mac framework Python often lacks local issuer certificates, which makes
    Discord login fail with CERTIFICATE_VERIFY_FAILED. certifi fixes it
    without disabling verification.
    """
    try:
        import ssl

        import certifi

        return aiohttp.TCPConnector(ssl=ssl.create_default_context(cafile=certifi.where()))
    except Exception:
        logger.exception("certifi SSL connector 建立失敗，改用預設連線")
        return None


_TABLEAU_LOCK = asyncio.Lock()
CACHE_DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tableau_cache.db")
TODAY_CACHE_TTL_SECONDS = 300
TODAY_SYNC_INTERVAL_SECONDS = int(os.getenv("TODAY_SYNC_INTERVAL_SECONDS", "300"))
HOURLY_SNAPSHOT_INTERVAL_SECONDS = int(os.getenv("HOURLY_SNAPSHOT_INTERVAL_SECONDS", "3600"))
# 每小時快照要抓的總代理；空字串代表全部合計。可用環境變數覆寫，逗號分隔。
SNAPSHOT_AGENTS = [a.strip() for a in os.getenv("SNAPSHOT_AGENTS", ",xinstar").split(",")]
SNAPSHOT_VIEW_ID = os.getenv(
    "SNAPSHOT_VIEW_ID", "701ba066-b7ce-486e-9695-2e1c203cb650"
)  # Overall: 整體
# Tableau view_id 為 UUID；不是 UUID 的 target 一律視為 view 名稱。
_VIEW_ID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)


_CACHE_DB_READY = False


def _cache_connection() -> sqlite3.Connection:
    """Open the cache DB; `timeout` makes concurrent writers wait instead of failing."""
    return sqlite3.connect(CACHE_DB_PATH, timeout=30)


@contextmanager
def _cache_transaction() -> Iterator[sqlite3.Connection]:
    """Yield a connection that commits on success, rolls back on error, always closes."""
    conn = _cache_connection()
    try:
        with conn:
            yield conn
    finally:
        conn.close()


def _ensure_column(conn: sqlite3.Connection, table: str, column: str, definition: str) -> None:
    existing = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
    if column not in existing:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")


def _init_cache_db() -> None:
    """Ensure the local SQLite cache table exists (idempotent; migration runs once)."""
    global _CACHE_DB_READY
    if _CACHE_DB_READY:
        return
    with _cache_transaction() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS view_cache (
                cache_key TEXT PRIMARY KEY,
                view_name TEXT NOT NULL,
                rows_json TEXT NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        # target / filters_json / partition_date 讓背景同步能重組查詢參數，
        # 並據此挑出仍需重刷的分區（partition_date 為空代表無日期維度，視為 live）。
        _ensure_column(conn, "view_cache", "target", "TEXT NOT NULL DEFAULT ''")
        _ensure_column(conn, "view_cache", "filters_json", "TEXT NOT NULL DEFAULT ''")
        _ensure_column(conn, "view_cache", "partition_date", "TEXT NOT NULL DEFAULT ''")
    _CACHE_DB_READY = True


def _make_cache_key(
    target: str,
    filters: Optional[Dict[str, str]],
    date_str: Optional[str],
) -> str:
    filter_part = json.dumps(filters or {}, sort_keys=True, ensure_ascii=False)
    return f"{target}|{filter_part}|{date_str or ''}"


def _get_cached_rows(
    cache_key: str,
    is_today: bool,
) -> Optional[Tuple[str, List[List[str]], float]]:
    """Return cached (view_name, rows, updated_at) if valid; historical dates never expire."""
    _init_cache_db()
    with _cache_transaction() as conn:
        row = conn.execute(
            "SELECT view_name, rows_json, updated_at FROM view_cache WHERE cache_key = ?",
            (cache_key,),
        ).fetchone()
    if not row:
        return None
    view_name, rows_json, updated_at = row
    if is_today and (time.time() - updated_at >= TODAY_CACHE_TTL_SECONDS):
        return None
    return view_name, json.loads(rows_json), updated_at


def _save_cached_rows(
    cache_key: str,
    view_name: str,
    rows: List[List[str]],
    *,
    target: str,
    filters: Optional[Dict[str, str]],
    partition_date: Optional[str],
) -> None:
    """Save or update cached CSV rows in local SQLite.

    歷史分區寫入後不再變動；today 與無日期維度的分區由背景同步定期重刷。
    """
    _init_cache_db()
    with _cache_transaction() as conn:
        conn.execute(
            """
            INSERT INTO view_cache
                (cache_key, view_name, rows_json, updated_at, target, filters_json, partition_date)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(cache_key) DO UPDATE SET
                view_name = excluded.view_name,
                rows_json = excluded.rows_json,
                updated_at = excluded.updated_at,
                target = excluded.target,
                filters_json = excluded.filters_json,
                partition_date = excluded.partition_date
            """,
            (
                cache_key,
                view_name,
                json.dumps(rows, ensure_ascii=False),
                time.time(),
                target,
                json.dumps(filters or {}, sort_keys=True, ensure_ascii=False),
                partition_date or "",
            ),
        )


def _build_tableau_auth() -> Union[TSC.TableauAuth, TSC.PersonalAccessTokenAuth]:
    """Create Tableau authentication credentials from environment variables."""
    site_id = os.getenv("TABLEAU_SITE_ID", "")
    token_name = os.getenv("TABLEAU_TOKEN_NAME")
    token_value = os.getenv("TABLEAU_TOKEN_VALUE")

    if token_name and token_value:
        return TSC.PersonalAccessTokenAuth(
            token_name=token_name,
            personal_access_token=token_value,
            site_id=site_id,
        )

    username = os.getenv("TABLEAU_USERNAME")
    password = os.getenv("TABLEAU_PASSWORD")
    if username and password:
        return TSC.TableauAuth(
            username=username,
            password=password,
            site_id=site_id,
        )

    raise ValueError(
        "請設定 Tableau 認證資訊：TABLEAU_TOKEN_NAME / TABLEAU_TOKEN_VALUE "
        "或 TABLEAU_USERNAME / TABLEAU_PASSWORD。"
    )


def fetch_tableau_view_image(
    view_id: Optional[str] = None,
    view_name: Optional[str] = None,
    filters: Optional[Dict[str, str]] = None,
) -> Tuple[str, bytes]:
    """Log into Tableau Server/Cloud and download the target View as PNG bytes."""
    server_url = os.getenv("TABLEAU_SERVER_URL")
    if not server_url:
        raise ValueError("請設定環境變數 TABLEAU_SERVER_URL。")

    if view_id is not None:
        target_id: Optional[str] = view_id
        target_name: Optional[str] = None
    elif view_name is not None:
        target_id = None
        target_name = view_name
    else:
        target_id = os.getenv("TABLEAU_VIEW_ID")
        target_name = os.getenv("TABLEAU_VIEW_NAME")

    if not target_id and not target_name:
        raise ValueError("請指定 view_id / view_name，或設定 TABLEAU_VIEW_ID / TABLEAU_VIEW_NAME。")

    auth = _build_tableau_auth()
    server = TSC.Server(server_url, use_server_version=True)

    with server.auth.sign_in(auth):
        if target_id:
            view = server.views.get_by_id(target_id)
        else:
            req_options = TSC.RequestOptions()
            req_options.filter.add(
                TSC.Filter(
                    TSC.RequestOptions.Field.Name,
                    TSC.RequestOptions.Operator.Equals,
                    target_name,
                )
            )
            matching_views, _ = server.views.get(req_options)
            if not matching_views:
                raise LookupError(f"找不到名稱為 '{target_name}' 的 Tableau View。")
            view = matching_views[0]

        image_options = TSC.ImageRequestOptions(
            imageresolution=TSC.ImageRequestOptions.Resolution.High,
            maxage=1,
        )
        if filters:
            for field, value in filters.items():
                image_options.vf(field, value)
        server.views.populate_image(view, image_options)
        if not view.image:
            raise RuntimeError(f"無法取得 View '{view.name}' 的圖片內容。")

        return view.name, view.image


def _sanitize_filename(name: str) -> str:
    safe = "".join(ch if ch.isalnum() or ch in ("-", "_") else "_" for ch in name).strip("_")
    return f"{safe or 'tableau_view'}.png"


class TableauCSVResult(NamedTuple):
    """CSV payload plus the freshness metadata the Discord reply needs."""

    view_name: str
    rows: List[List[str]]
    synced_at: float
    is_live: bool  # 含 today / 無日期維度分區，需背景同步重刷


def fetch_tableau_view_csv(
    view_id: Optional[str] = None,
    view_name: Optional[str] = None,
    filters: Optional[Dict[str, str]] = None,
    dates: Optional[List[str]] = None,
) -> TableauCSVResult:
    """Log into Tableau Server/Cloud and download the target View as CSV rows."""
    server_url = os.getenv("TABLEAU_SERVER_URL")
    if not server_url:
        raise ValueError("請設定環境變數 TABLEAU_SERVER_URL。")

    if view_id is not None:
        target_id: Optional[str] = view_id
        target_name: Optional[str] = None
    elif view_name is not None:
        target_id = None
        target_name = view_name
    else:
        target_id = os.getenv("TABLEAU_VIEW_ID")
        target_name = os.getenv("TABLEAU_VIEW_NAME")

    if not target_id and not target_name:
        raise ValueError("請指定 view_id / view_name，或設定 TABLEAU_VIEW_ID / TABLEAU_VIEW_NAME。")

    target_key = target_id or target_name or ""
    today_str = datetime.now().strftime("%m/%d/%Y")

    if dates:
        combined_rows: List[List[str]] = []
        resolved_name: Optional[str] = None
        missing_dates: List[str] = []
        cached_by_date: Dict[str, List[List[str]]] = {}
        synced_by_date: Dict[str, float] = {}

        for dt in dates:
            ck = _make_cache_key(target_key, filters, dt)
            cached = _get_cached_rows(ck, is_today=(dt == today_str))
            if cached is not None:
                resolved_name = cached[0]
                cached_by_date[dt] = cached[1]
                synced_by_date[dt] = cached[2]
            else:
                missing_dates.append(dt)

        if missing_dates:
            auth = _build_tableau_auth()
            server = TSC.Server(server_url, use_server_version=True)
            with server.auth.sign_in(auth):
                if target_id:
                    view = server.views.get_by_id(target_id)
                else:
                    req_options = TSC.RequestOptions()
                    req_options.filter.add(
                        TSC.Filter(
                            TSC.RequestOptions.Field.Name,
                            TSC.RequestOptions.Operator.Equals,
                            target_name,
                        )
                    )
                    matching_views, _ = server.views.get(req_options)
                    if not matching_views:
                        raise LookupError(f"找不到名稱為 '{target_name}' 的 Tableau View。")
                    view = matching_views[0]

                resolved_name = view.name
                for dt in missing_dates:
                    csv_options = TSC.CSVRequestOptions(maxage=1)
                    if filters:
                        for field, value in filters.items():
                            csv_options.vf(field, value)
                    csv_options.vf("時間_", dt)
                    server.views.populate_csv(view, csv_options)
                    raw_text = b"".join(view.csv).decode("utf-8-sig", errors="replace")
                    rows = [
                        row
                        for row in csv.reader(io.StringIO(raw_text))
                        if any(cell.strip() for cell in row)
                    ]
                    cached_by_date[dt] = rows
                    synced_by_date[dt] = time.time()
                    _save_cached_rows(
                        _make_cache_key(target_key, filters, dt),
                        view.name,
                        rows,
                        target=target_key,
                        filters=filters,
                        partition_date=dt,
                    )

        synced_times: List[float] = []
        is_live = False
        for dt in dates:
            rows = cached_by_date.get(dt, [])
            if not rows:
                continue
            if not combined_rows:
                combined_rows.append(["日期"] + rows[0])
            for r in rows[1:]:
                combined_rows.append([dt] + r)
            synced_times.append(synced_by_date[dt])
            is_live = is_live or dt == today_str

        return TableauCSVResult(
            resolved_name or target_key,
            combined_rows,
            max(synced_times) if synced_times else 0.0,
            is_live,
        )

    ck = _make_cache_key(target_key, filters, None)
    cached = _get_cached_rows(ck, is_today=True)
    if cached is not None:
        # 無日期維度的分區一律視為 live，與讀取時的 is_today=True 對齊。
        return TableauCSVResult(cached[0], cached[1], cached[2], True)

    auth = _build_tableau_auth()
    server = TSC.Server(server_url, use_server_version=True)

    with server.auth.sign_in(auth):
        if target_id:
            view = server.views.get_by_id(target_id)
        else:
            req_options = TSC.RequestOptions()
            req_options.filter.add(
                TSC.Filter(
                    TSC.RequestOptions.Field.Name,
                    TSC.RequestOptions.Operator.Equals,
                    target_name,
                )
            )
            matching_views, _ = server.views.get(req_options)
            if not matching_views:
                raise LookupError(f"找不到名稱為 '{target_name}' 的 Tableau View。")
            view = matching_views[0]

        csv_options = TSC.CSVRequestOptions(maxage=1)
        if filters:
            for field, value in filters.items():
                csv_options.vf(field, value)
        server.views.populate_csv(view, csv_options)
        raw_text = b"".join(view.csv).decode("utf-8-sig", errors="replace")
        rows = [
            row for row in csv.reader(io.StringIO(raw_text)) if any(cell.strip() for cell in row)
        ]
        _save_cached_rows(
            ck,
            view.name,
            rows,
            target=target_key,
            filters=filters,
            partition_date=None,
        )
        return TableauCSVResult(view.name, rows, time.time(), True)


def _format_csv_table(rows: List[List[str]], max_rows: int = 30) -> str:
    """Format CSV rows into an aligned monospace table for Discord."""
    if not rows:
        return "（無資料）"
    display_rows = rows[:max_rows]
    col_count = max(len(r) for r in display_rows)
    widths = [0] * col_count
    for row in display_rows:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], len(cell))

    lines = []
    for idx, row in enumerate(display_rows):
        padded = [(row[i] if i < len(row) else "").ljust(widths[i]) for i in range(col_count)]
        lines.append(" | ".join(padded))
        if idx == 0 and len(display_rows) > 1:
            lines.append("-+-".join("-" * w for w in widths))

    if len(rows) > max_rows:
        lines.append(f"...（共 {len(rows) - 1} 筆，已截斷顯示前 {max_rows - 1} 筆）")

    table_text = "\n".join(lines)
    if len(table_text) > 1850:
        table_text = table_text[:1840] + "\n...（內容過長已截斷）"
    return f"```\n{table_text}\n```"


def _format_freshness(result: TableauCSVResult) -> str:
    """Label how fresh the numbers are; live data must never omit this."""
    if not result.synced_at:
        return ""
    local = datetime.fromtimestamp(result.synced_at).strftime("%Y/%m/%d %H:%M")
    if not result.is_live:
        return f"資料截至：{local}（歷史資料，已定案）"
    if time.time() - result.synced_at <= TODAY_CACHE_TTL_SECONDS:
        return f"資料截至：{local}（即時）"
    return f"資料截至：{local}（本地快照，背景同步中）"


async def send_table_to_channel(
    channel: discord.abc.Messageable,
    view_id: Optional[str] = None,
    view_name: Optional[str] = None,
    filters: Optional[Dict[str, str]] = None,
    dates: Optional[List[str]] = None,
) -> str:
    """Fetch Tableau View CSV data and send it as a formatted text table to Discord."""
    async with _TABLEAU_LOCK:
        result = await asyncio.to_thread(
            fetch_tableau_view_csv,
            view_id,
            view_name,
            filters,
            dates,
        )
    resolved_name, rows = result.view_name, result.rows
    if len(rows) <= 1:
        await channel.send(
            content=f"⚠️ **查無資料**：在 **{resolved_name}** 找不到符合條件的數據（請確認遊戲代號、總代理或日期是否正確）。"
        )
        return resolved_name
    table_block = _format_csv_table(rows)
    header = f"📊 Tableau 資料表：**{resolved_name}**"
    freshness = _format_freshness(result)
    if freshness:
        header = f"{header}\n{freshness}"
    await channel.send(content=f"{header}\n{table_block}")
    return resolved_name


async def _sync_live_partitions() -> int:
    """Re-fetch every live partition so local data keeps up without user queries.

    只重刷 today 與無日期維度的分區；歷史分區寫入後不變，不需同步。
    """
    today_str = datetime.now().strftime("%m/%d/%Y")
    _init_cache_db()
    with _cache_transaction() as conn:
        pending = conn.execute(
            "SELECT target, filters_json, partition_date FROM view_cache "
            "WHERE partition_date = ? OR partition_date = ''",
            (today_str,),
        ).fetchall()

    refreshed = 0
    for target, filters_json, partition_date in pending:
        if not target:
            logger.warning("略過缺少 target 的快取分區 partition_date=%s", partition_date or "(無)")
            continue
        try:
            filters = json.loads(filters_json) if filters_json else None
        except json.JSONDecodeError:
            logger.warning("快取 filters_json 無法解析，改以無篩選同步：%s", filters_json)
            filters = None

        is_view_id = bool(_VIEW_ID_RE.match(target))
        try:
            async with _TABLEAU_LOCK:
                await asyncio.to_thread(
                    fetch_tableau_view_csv,
                    view_id=target if is_view_id else None,
                    view_name=None if is_view_id else target,
                    filters=filters,
                    dates=[partition_date] if partition_date else None,
                )
            refreshed += 1
        except Exception:
            logger.exception(
                "同步分區失敗 target=%s partition_date=%s", target, partition_date or "(無)"
            )
    return refreshed


async def _live_partition_sync_loop() -> None:
    """Background loop that keeps today's cached partitions fresh."""
    logger.info("today 分區背景同步已啟動，間隔 %s 秒", TODAY_SYNC_INTERVAL_SECONDS)
    while True:
        # 先等待，避免與啟動時的自動發送重複打 Tableau。
        await asyncio.sleep(TODAY_SYNC_INTERVAL_SECONDS)
        try:
            refreshed = await _sync_live_partitions()
            if refreshed:
                logger.info("背景同步完成，更新 %s 個分區", refreshed)
        except Exception:
            logger.exception("背景同步失敗")


def _init_snapshot_db() -> None:
    """Ensure hourly_snapshot table exists in the same local SQLite DB."""
    _init_cache_db()
    with _cache_transaction() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS hourly_snapshot (
                snapshot_at REAL NOT NULL,
                snapshot_time TEXT NOT NULL,
                date_str TEXT NOT NULL,
                master_agent TEXT NOT NULL DEFAULT '',
                game_id TEXT NOT NULL DEFAULT '',
                measure_name TEXT NOT NULL,
                measure_value TEXT NOT NULL
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_hourly_snapshot "
            "ON hourly_snapshot(date_str, master_agent, game_id, snapshot_at)"
        )


def _save_hourly_snapshot(rows: List[List[str]], *, date_str: str, master_agent: str) -> int:
    """Store Overall Measure Names/Values rows as one hourly snapshot."""
    _init_snapshot_db()
    now = time.time()
    snapshot_time = datetime.fromtimestamp(now).strftime("%Y-%m-%d %H:%M:%S")
    saved = 0
    with _cache_transaction() as conn:
        for row in rows[
            1:
        ]:  # skip header; with dates, row is [日期, Measure Names, Measure Values]
            cells = row[1:] if len(row) >= 3 and row[0] == date_str else row
            if len(cells) < 2 or not cells[0].strip():
                continue
            conn.execute(
                "INSERT INTO hourly_snapshot "
                "(snapshot_at, snapshot_time, date_str, master_agent, game_id, measure_name, measure_value) "
                "VALUES (?, ?, ?, ?, '', ?, ?)",
                (now, snapshot_time, date_str, master_agent, cells[0].strip(), cells[1].strip()),
            )
            saved += 1
    return saved


async def _take_hourly_snapshot() -> int:
    """Fetch today's Overall data per masterAgent and store locally.

    時間範圍與總代理都寫進 log 與資料表，查詢時不會誤判範圍。
    masterAgent 是已驗證的篩選欄位名稱（總代理會被 Tableau 忽略）。
    """
    today_str = datetime.now().strftime("%m/%d/%Y")
    total_saved = 0
    for agent in SNAPSHOT_AGENTS:
        filters = {"masterAgent": agent} if agent else None
        try:
            async with _TABLEAU_LOCK:
                result = await asyncio.to_thread(
                    fetch_tableau_view_csv,
                    view_id=SNAPSHOT_VIEW_ID,
                    filters=filters,
                    dates=[today_str],
                )
            saved = _save_hourly_snapshot(result.rows, date_str=today_str, master_agent=agent)
            total_saved += saved
            logger.info(
                "每小時快照完成 date=%s masterAgent=%s rows=%s saved=%s",
                today_str,
                agent or "(全部)",
                len(result.rows),
                saved,
            )
        except Exception:
            logger.exception("每小時快照失敗 date=%s masterAgent=%s", today_str, agent or "(全部)")
    return total_saved


async def _hourly_snapshot_loop() -> None:
    logger.info(
        "每小時快照已啟動，間隔 %s 秒，總代理 %s", HOURLY_SNAPSHOT_INTERVAL_SECONDS, SNAPSHOT_AGENTS
    )
    while True:
        try:
            await _take_hourly_snapshot()
        except Exception:
            logger.exception("每小時快照迴圈失敗")
        await asyncio.sleep(HOURLY_SNAPSHOT_INTERVAL_SECONDS)


async def parse_natural_language_request(user_text: str) -> Dict[str, Any]:
    """Use Gemini API to decide if a natural-language request can be fulfilled and extract parameters."""
    api_key = os.getenv("GEMINI_API_KEY")
    if not api_key:
        raise ValueError("請設定環境變數 GEMINI_API_KEY。")

    today_str = datetime.now().strftime("%m/%d/%Y")
    prompt = (
        f"你是 Tableau Discord 機器人的意圖解析器（今天日期：{today_str}）。請判斷使用者的自然語言請求是否可以透過 Tableau 報表查詢完成，"
        "並只輸出 JSON（不要其他文字）。\n"
        "可用報表（預設站台 cg / Xin星城）：\n"
        "- Overall: 整體 (view_id: 701ba066-b7ce-486e-9695-2e1c203cb650) -> 含 RTP(機率)、營收、Round、人數、押注\n"
        "- 日告警儀表板 -星城 (view_id: 719d146b-7951-4ec7-be06-b089c1ac1535)\n"
        "- 小時告警儀表板-星城 (view_id: 5cce05a4-a49b-4423-826f-3e7d9324c419)\n"
        "- 數值追蹤(1) (view_id: 0b4b7526-d8bd-4ac9-8120-38ea0fa79d54)\n"
        "- 遊戲大排表 (view_id: c3747998-2d78-4977-b1a2-feef1c7134e6)\n"
        "規則：\n"
        '- 只要使用者想查詢數據、RTP、營收、人數、統計或表格，mode 請設為 "table"。\n'
        '- 只有使用者明確要求「圖」「圖表」「截圖」「圖片」時，mode 才設為 "image"。\n'
        "- 若有指定總代理（例如 xinstart），請填入 agent；未指定則為 null。\n"
        '- 若使用者要查每個代理、所有代理、線上代理的比較或排名，mode 請設為 "agents_compare"，agent 設為 null，dates 填今天日期。\n'
        '- 若使用者要查某代理底下遊戲輸贏排行、遊戲排名，mode 請設為 "game_ranking"，agent 填該總代理，dates 填日期。\n'
        "- 若有指定日期（如今天、昨天、這三天），請換算為 MM/DD/YYYY 陣列填入 dates；未指定則為 null。\n"
        "JSON 格式：\n"
        '{"can_do": true/false, "reply": "繁體中文簡短回覆", "mode": "table" 或 "image" 或 "agents_compare" 或 "game_ranking", '
        '"view_id": "對應的view_id或null", "view_name": "其他報表名稱或null", '
        '"game_id": "遊戲代號如0068或null", "agent": "總代理名稱或null", "dates": ["MM/DD/YYYY"] 或 null}\n'
        f"使用者訊息：{user_text}"
    )

    url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-3.5-flash-lite:generateContent?key={api_key}"
    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"responseMimeType": "application/json"},
    }
    async with aiohttp.ClientSession(connector=_ssl_connector()) as session:
        async with session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=20)) as resp:
            if resp.status >= 400:
                body = await resp.text()
                raise RuntimeError(f"Gemini API 錯誤 ({resp.status}): {body[:200]}")
            data = await resp.json()

    text = data["candidates"][0]["content"]["parts"][0]["text"]
    return json.loads(text)


ONLINE_AGENTS = [
    a.strip()
    for a in os.getenv(
        "ONLINE_AGENTS",
        "xinstar,jinheya,mmbmh01,ntccny,ntcmmk,ntcphp,ntcthb8,ntcusd,ntcvnd,sscssc,wgcasino,wukongdemo",
    ).split(",")
    if a.strip()
]


def _measure_float(rows, *names):
    measures = {
        (r[1] if len(r) > 2 else r[0]).strip(): (r[2] if len(r) > 2 else r[1]).strip()
        for r in rows[1:]
        if len(r) > 1
    }
    for name in names:
        if name in measures:
            try:
                return float(measures[name].replace(",", "").replace("$", "").replace("%", ""))
            except ValueError:
                return None
    return None


def _fetch_agents_raw(date_iso: str):
    """Today per masterAgent from raw datasources (xinstarData/gkData/mabuGrData...)."""
    server_url = os.getenv("TABLEAU_SERVER_URL")
    auth = _build_tableau_auth()
    server = TSC.Server(server_url, use_server_version=True)
    results = []
    sources = []
    with server.auth.sign_in(auth):
        headers = {"X-Tableau-Auth": server.auth_token, "Content-Type": "application/json"}
        for ds in TSC.Pager(server.datasources):
            if not ds.name.lower().endswith("data"):
                continue
            payload = {
                "datasource": {"datasourceLuid": ds.id},
                "query": {
                    "fields": [
                        {"fieldCaption": "masterAgent"},
                        {"fieldCaption": "totalBet", "function": "SUM"},
                        {"fieldCaption": "totalWinlose", "function": "SUM"},
                        {"fieldCaption": "Round", "function": "SUM"},
                        {"fieldCaption": "memberID", "function": "COUNTD"},
                    ],
                    "filters": [
                        {
                            "field": {"fieldCaption": "dayTime"},
                            "filterType": "SET",
                            "values": [date_iso],
                            "exclude": False,
                        }
                    ],
                },
            }
            resp = requests.post(
                server_url + "/api/v1/vizql-data-service/query-datasource",
                json=payload,
                headers=headers,
                timeout=120,
            )
            if resp.status_code != 200:
                continue
            rows = resp.json().get("data", [])
            if rows:
                sources.append(ds.name)
            for r in rows:
                bet = r.get("SUM(totalBet)") or 0
                winlose = r.get("SUM(totalWinlose)") or 0
                results.append(
                    (
                        r.get("masterAgent"),
                        (bet + winlose) / bet if bet else None,
                        -winlose,
                        bet,
                        r.get("COUNTD(memberID)"),
                        r.get("SUM(Round)"),
                        ds.name,
                    )
                )
    return results, sources


async def send_agents_compare_to_channel(channel, dates=None) -> None:
    """Today per online masterAgent comparison from raw datasources."""
    now = datetime.now()
    if dates:
        m, d, y = dates[0].split("/")
        date_iso = f"{y}-{int(m):02d}-{int(d):02d}"
    else:
        date_iso = now.strftime("%Y-%m-%d")
    async with _TABLEAU_LOCK:
        results, sources = await asyncio.to_thread(_fetch_agents_raw, date_iso)
    header = (
        f"📊 今天線上代理比較（原始資料 {'/'.join(sources) or '無'}）\n"
        f"時間範圍：{date_iso} 00:00 ～ {now:%H:%M} (Asia/Taipei)，區分總代理 masterAgent"
    )
    if not results:
        await channel.send(content=f"{header}\n⚠️ 今天無任何代理有資料。")
        return
    results.sort(key=lambda x: -(x[3] or 0))

    def fmt(v, pct=False):
        if v is None:
            return "(未顯示)"
        return f"{v * 100:.2f}%" if pct else f"{v:,.0f}"

    total_bet = sum(x[3] or 0 for x in results)
    top_bet = max(results, key=lambda x: x[3] or 0)
    analysis = (
        f"押注最高 {top_bet[0]}（{fmt(top_bet[3])}，佔 {top_bet[3] / total_bet * 100:.1f}%），RTP {fmt(top_bet[1], True)}"
        if total_bet
        else ""
    )
    # English headers + right-aligned numbers keep Discord monospace aligned.
    lines = [
        f"{'agent':<12} {'RTP':>8} {'revenue':>12} {'totalBet':>14} {'people':>7} {'rounds':>9}  source",
        "-" * 82,
    ]
    for agent, rtp, rev, bet, people, rounds, ds_name in results:
        lines.append(
            f"{str(agent):<12} {fmt(rtp, True):>8} {fmt(rev):>12} {fmt(bet):>14} "
            f"{fmt(people):>7} {fmt(rounds):>9}  {ds_name}"
        )
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(
        [
            "date",
            "time_range",
            "masterAgent",
            "RTP",
            "totalRevenue",
            "totalBet",
            "people",
            "rounds",
            "datasource",
        ]
    )
    for agent, rtp, rev, bet, people, rounds, ds_name in results:
        writer.writerow(
            [
                date_iso,
                f"00:00-{now:%H:%M} Asia/Taipei",
                agent,
                f"{rtp:.6f}" if rtp is not None else "",
                rev,
                bet,
                people,
                rounds,
                ds_name,
            ]
        )
    csv_file = discord.File(
        fp=io.BytesIO(buf.getvalue().encode("utf-8-sig")), filename=f"agents_compare_{date_iso}.csv"
    )
    await channel.send(
        content=f"{header}\n```\n" + "\n".join(lines) + f"\n```\n分析：{analysis}。", file=csv_file
    )


def _fetch_game_ranking_raw(date_iso: str, agent: str):
    """Game win/lose ranking under one masterAgent, raw datasources."""
    server_url = os.getenv("TABLEAU_SERVER_URL")
    auth = _build_tableau_auth()
    server = TSC.Server(server_url, use_server_version=True)
    results = []
    with server.auth.sign_in(auth):
        headers = {"X-Tableau-Auth": server.auth_token, "Content-Type": "application/json"}
        for ds in TSC.Pager(server.datasources):
            if not ds.name.lower().endswith("data"):
                continue
            payload = {
                "datasource": {"datasourceLuid": ds.id},
                "query": {
                    "fields": [
                        {"fieldCaption": "gameID"},
                        {"fieldCaption": "gameName_tw"},
                        {"fieldCaption": "totalBet", "function": "SUM"},
                        {"fieldCaption": "totalWinlose", "function": "SUM"},
                        {"fieldCaption": "Round", "function": "SUM"},
                        {"fieldCaption": "memberID", "function": "COUNTD"},
                    ],
                    "filters": [
                        {
                            "field": {"fieldCaption": "dayTime"},
                            "filterType": "SET",
                            "values": [date_iso],
                            "exclude": False,
                        },
                        {
                            "field": {"fieldCaption": "masterAgent"},
                            "filterType": "SET",
                            "values": [agent],
                            "exclude": False,
                        },
                    ],
                },
            }
            resp = requests.post(
                server_url + "/api/v1/vizql-data-service/query-datasource",
                json=payload,
                headers=headers,
                timeout=120,
            )
            if resp.status_code != 200:
                continue
            for r in resp.json().get("data", []):
                bet = r.get("SUM(totalBet)") or 0
                winlose = r.get("SUM(totalWinlose)") or 0
                results.append(
                    (
                        r.get("gameID"),
                        r.get("gameName_tw"),
                        (bet + winlose) / bet if bet else None,
                        -winlose,
                        bet,
                        r.get("COUNTD(memberID)"),
                        r.get("SUM(Round)"),
                        ds.name,
                    )
                )
    results.sort(key=lambda x: -(x[3] or 0))
    return results


async def send_game_ranking_to_channel(channel, agent=None, dates=None) -> None:
    now = datetime.now()
    if dates:
        m, d, y = dates[0].split("/")
        date_iso = f"{y}-{int(m):02d}-{int(d):02d}"
    else:
        date_iso = now.strftime("%Y-%m-%d")
    agent = {"Xin星城": "xinstar", "星城": "xinstar", "xinstart": "xinstar"}.get(agent, agent)
    if not agent:
        await channel.send(content="請指定總代理，例如：查 ace8866 今天遊戲輸贏排行")
        return
    async with _TABLEAU_LOCK:
        results = await asyncio.to_thread(_fetch_game_ranking_raw, date_iso, agent)
    header = (
        f"📊 {agent} 遊戲輸贏排行（原始資料）\n"
        f"時間範圍：{date_iso} 00:00 ～ {now:%H:%M} (Asia/Taipei)，總代理 masterAgent={agent}，依營收排序"
    )
    if not results:
        await channel.send(content=f"{header}\n⚠️ 查無資料，請確認代理名稱和日期。")
        return

    def fmt(v, pct=False):
        if v is None:
            return "(未顯示)"
        return f"{v * 100:.2f}%" if pct else f"{v:,.0f}"

    lines = [
        f"{'game':<8} {'RTP':>8} {'revenue':>12} {'totalBet':>14} {'people':>7} {'rounds':>9}",
        "-" * 66,
    ]
    for game_id, game_name, rtp, rev, bet, people, rounds, ds_name in results[:30]:
        lines.append(
            f"{str(game_id):<8} {fmt(rtp, True):>8} {fmt(rev):>12} {fmt(bet):>14} {fmt(people):>7} {fmt(rounds):>9}"
        )
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(
        [
            "date",
            "masterAgent",
            "gameID",
            "gameName_tw",
            "RTP",
            "totalRevenue",
            "totalBet",
            "people",
            "rounds",
            "datasource",
        ]
    )
    for game_id, game_name, rtp, rev, bet, people, rounds, ds_name in results:
        writer.writerow(
            [
                date_iso,
                agent,
                game_id,
                game_name,
                f"{rtp:.6f}" if rtp is not None else "",
                rev,
                bet,
                people,
                rounds,
                ds_name,
            ]
        )
    csv_file = discord.File(
        fp=io.BytesIO(buf.getvalue().encode("utf-8-sig")),
        filename=f"game_ranking_{agent}_{date_iso}.csv",
    )
    await channel.send(content=f"{header}\n```\n" + "\n".join(lines) + "\n```", file=csv_file)


# --- AI query module: Gemini decides the query, program only executes ---
AI_DIMENSIONS = {
    "masterAgent",
    "agentID",
    "source",
    "gameID",
    "gameName_tw",
    "dayTime",
    "platformName",
    "currencyType",
}
AI_FILTERS = {"masterAgent", "agentID", "source", "gameID"}


async def ai_plan_query(user_text: str) -> Dict[str, Any]:
    """Gemini turns natural language into a validated query spec (JSON only)."""
    api_key = os.getenv("GEMINI_API_KEY")
    if not api_key:
        raise ValueError("請設定環境變數 GEMINI_API_KEY。")
    today = datetime.now().strftime("%Y-%m-%d")
    prompt = (
        f"你是 Tableau 原始資料查詢規劃器，今天 {today} (Asia/Taipei)。只輸出 JSON。\n"
        "資料來源是 cg 站點的 *Data 原始資料（xinstarData 星城、gkData GK，之後 mabuGrData）。\n"
        "已知總代理 masterAgent：xinstar、ace8866、jzcom88、gglory7733、dzwgame。source：MB、WTG（WTG 是 Xin）。\n"
        "可用分組欄位 group_by 只能選：masterAgent, agentID, source, gameID, gameName_tw, dayTime, platformName, currencyType。\n"
        "指標固定計算 RTP、營收、總押注、人數、局數，不用選。\n"
        "規則：問每個代理比較 group_by=[masterAgent]；問某代理遊戲排行 group_by=[gameID,gameName_tw] 並 filters.masterAgent=該代理；"
        "問 source 比較 group_by=[source]；問每天趨勢 group_by=[dayTime]。日期換算成 YYYY-MM-DD 陣列 dates，未指定用今天。\n"
        "sort 只能選 revenue, totalBet, rtp, rounds, people。limit 預設 30。\n"
        'JSON：{"can_do":true,"reply":"繁體中文簡短回覆","group_by":["masterAgent"],'
        '"filters":{"masterAgent":null,"source":null,"gameID":null},"dates":["YYYY-MM-DD"],"sort":"revenue","limit":30}\n'
        f"使用者訊息：{user_text}"
    )

    async def _call(provider_name: str):
        if provider_name == "locmodel":
            loc_url = os.getenv("LOCMODEL_URL", "http://localhost:8686/v1/chat/completions")
            loc_model = os.getenv(
                "LOCMODEL_MODEL",
                "/Users/user/AI-Models/unsloth__Qwen3.6-35B-A3B-GGUF/Qwen3.6-35B-A3B-UD-Q3_K_XL.gguf",
            )
            payload = {
                "model": loc_model,
                "messages": [{"role": "user", "content": prompt}],
                "response_format": {"type": "json_object"},
            }
            async with aiohttp.ClientSession(connector=_ssl_connector()) as session:
                async with session.post(
                    loc_url, json=payload, timeout=aiohttp.ClientTimeout(total=180)
                ) as resp:
                    if resp.status >= 400:
                        raise RuntimeError(
                            f"LocModel API 錯誤 ({resp.status}): {(await resp.text())[:200]}"
                        )
                    data = await resp.json()
            text = data["choices"][0]["message"]["content"]
            return json.loads(text[text.index("{") : text.rindex("}") + 1])
        if provider_name == "opencode":
            oc_key = os.getenv("OPENCODE_API_KEY")
            oc_model = os.getenv("OPENCODE_MODEL", "deepseek-v4-flash-free")
            headers = {"Content-Type": "application/json"}
            if oc_key:
                headers["x-api-key"] = oc_key
                headers["Authorization"] = f"Bearer {oc_key}"
            payload = {
                "model": oc_model,
                "messages": [{"role": "user", "content": prompt}],
                "response_format": {"type": "json_object"},
            }
            async with aiohttp.ClientSession(connector=_ssl_connector()) as session:
                async with session.post(
                    "https://opencode.ai/zen/v1/chat/completions",
                    json=payload,
                    headers=headers,
                    timeout=aiohttp.ClientTimeout(total=30),
                ) as resp:
                    if resp.status >= 400:
                        raise RuntimeError(
                            f"OpenCode API 錯誤 ({resp.status}): {(await resp.text())[:200]}"
                        )
                    data = await resp.json()
            text = data["choices"][0]["message"]["content"]
            return json.loads(text[text.index("{") : text.rindex("}") + 1])
        url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-3.5-flash-lite:generateContent?key={api_key}"
        payload = {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {"responseMimeType": "application/json"},
        }
        async with aiohttp.ClientSession(connector=_ssl_connector()) as session:
            async with session.post(
                url, json=payload, timeout=aiohttp.ClientTimeout(total=20)
            ) as resp:
                if resp.status >= 400:
                    raise RuntimeError(
                        f"Gemini API 錯誤 ({resp.status}): {(await resp.text())[:200]}"
                    )
                data = await resp.json()
        return json.loads(data["candidates"][0]["content"]["parts"][0]["text"])

    primary = os.getenv("AI_PROVIDER", "gemini").lower()
    order = [primary] + [x for x in ("gemini", "opencode", "locmodel") if x != primary]
    spec = None
    last_exc = None
    for provider_name in order:
        try:
            spec = await _call(provider_name)
            break
        except Exception as exc:
            last_exc = exc
            logger.warning("AI 模型 %s 失敗，改用下一個備援：%s", provider_name, exc)
    if spec is None:
        raise last_exc
    # Validate against whitelist; AI output is never executed unchecked.
    spec["group_by"] = [g for g in spec.get("group_by", ["masterAgent"]) if g in AI_DIMENSIONS] or [
        "masterAgent"
    ]
    spec["filters"] = {
        k: v for k, v in (spec.get("filters") or {}).items() if k in AI_FILTERS and v
    }
    if spec["filters"].get("masterAgent") in ("Xin星城", "星城", "xinstart"):
        spec["filters"]["masterAgent"] = "xinstar"
    if spec["filters"].get("source") in ("Xin", "XIN", "xin"):
        spec["filters"]["source"] = "WTG"
    spec["dates"] = spec.get("dates") or [today]
    spec["sort"] = (
        spec.get("sort")
        if spec.get("sort") in ("revenue", "totalBet", "rtp", "rounds", "people")
        else "revenue"
    )
    spec["limit"] = min(int(spec.get("limit") or 30), 100)
    return spec


def _fetch_ai_query_raw(spec: Dict[str, Any]):
    server_url = os.getenv("TABLEAU_SERVER_URL")
    auth = _build_tableau_auth()
    server = TSC.Server(server_url, use_server_version=True)
    results, sources = [], []
    with server.auth.sign_in(auth):
        headers = {"X-Tableau-Auth": server.auth_token, "Content-Type": "application/json"}
        for ds in TSC.Pager(server.datasources):
            if not ds.name.lower().endswith("data"):
                continue
            fields = [{"fieldCaption": g} for g in spec["group_by"]] + [
                {"fieldCaption": "totalBet", "function": "SUM"},
                {"fieldCaption": "totalWinlose", "function": "SUM"},
                {"fieldCaption": "Round", "function": "SUM"},
                {"fieldCaption": "memberID", "function": "COUNTD"},
            ]
            filters = [
                {
                    "field": {"fieldCaption": "dayTime"},
                    "filterType": "SET",
                    "values": spec["dates"],
                    "exclude": False,
                }
            ]
            for k, v in spec["filters"].items():
                filters.append(
                    {
                        "field": {"fieldCaption": k},
                        "filterType": "SET",
                        "values": [v],
                        "exclude": False,
                    }
                )
            payload = {
                "datasource": {"datasourceLuid": ds.id},
                "query": {"fields": fields, "filters": filters},
            }
            resp = requests.post(
                server_url + "/api/v1/vizql-data-service/query-datasource",
                json=payload,
                headers=headers,
                timeout=120,
            )
            if resp.status_code != 200:
                continue
            rows = resp.json().get("data", [])
            if rows:
                sources.append(ds.name)
            for r in rows:
                bet = r.get("SUM(totalBet)") or 0
                winlose = r.get("SUM(totalWinlose)") or 0
                results.append(
                    {
                        "group": [str(r.get(g, "")) for g in spec["group_by"]],
                        "rtp": (bet + winlose) / bet if bet else None,
                        "revenue": -winlose,
                        "totalBet": bet,
                        "people": r.get("COUNTD(memberID)"),
                        "rounds": r.get("SUM(Round)"),
                        "datasource": ds.name,
                    }
                )
    results.sort(key=lambda x: -(x.get(spec["sort"]) or 0))
    return results[: spec["limit"]], sources


async def send_ai_query_to_channel(channel, user_text: str) -> None:
    spec = await ai_plan_query(user_text)
    if not spec.get("can_do", True):
        await channel.send(content=spec.get("reply") or "目前無法處理此請求。")
        return
    if spec.get("reply"):
        await channel.send(content=spec["reply"])
    now = datetime.now()
    async with _TABLEAU_LOCK:
        results, sources = await asyncio.to_thread(_fetch_ai_query_raw, spec)
    dates_label = ", ".join(spec["dates"])
    filter_label = ", ".join(f"{k}={v}" for k, v in spec["filters"].items()) or "全部總代理"
    header = (
        f"📊 AI 查詢（原始資料 {'/'.join(sources) or '無'}）\n"
        f"時間範圍：{dates_label} 00:00 ～ {now:%H:%M} (Asia/Taipei)，{filter_label}，"
        f"分組 {'/'.join(spec['group_by'])}，依 {spec['sort']} 排序"
    )
    if not results:
        await channel.send(content=f"{header}\n⚠️ 查無資料，請確認代理、遊戲或日期。")
        return

    def fmt(v, pct=False):
        if v is None:
            return "(未顯示)"
        return f"{v * 100:.2f}%" if pct else f"{v:,.0f}"

    group_w = max(12, max(len(" ".join(r["group"])) for r in results))
    lines = [
        f"{'group':<{group_w}} {'RTP':>8} {'revenue':>12} {'totalBet':>14} {'people':>7} {'rounds':>9}  source",
        "-" * (group_w + 70),
    ]
    for r in results:
        label = " ".join(r["group"])
        if label == "WTG":
            label = "WTG(Xin)"
        lines.append(
            f"{label:<{group_w}} {fmt(r['rtp'], True):>8} {fmt(r['revenue']):>12} "
            f"{fmt(r['totalBet']):>14} {fmt(r['people']):>7} {fmt(r['rounds']):>9}  {r['datasource']}"
        )
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(
        [
            "dates",
            "group_by",
            "group",
            "RTP",
            "totalRevenue",
            "totalBet",
            "people",
            "rounds",
            "datasource",
        ]
    )
    for r in results:
        writer.writerow(
            [
                dates_label,
                "/".join(spec["group_by"]),
                " ".join(r["group"]),
                f"{r['rtp']:.6f}" if r["rtp"] is not None else "",
                r["revenue"],
                r["totalBet"],
                r["people"],
                r["rounds"],
                r["datasource"],
            ]
        )
    csv_file = discord.File(
        fp=io.BytesIO(buf.getvalue().encode("utf-8-sig")),
        filename=f"ai_query_{spec['dates'][0]}.csv",
    )
    await channel.send(content=f"{header}\n```\n" + "\n".join(lines) + "\n```", file=csv_file)


async def send_view_to_channel(
    channel: discord.abc.Messageable,
    view_id: Optional[str] = None,
    view_name: Optional[str] = None,
    filters: Optional[Dict[str, str]] = None,
) -> str:
    """Fetch a Tableau View image in a worker thread and send it to a Discord channel."""
    resolved_name, image_bytes = await asyncio.to_thread(
        fetch_tableau_view_image,
        view_id,
        view_name,
        filters,
    )
    filename = _sanitize_filename(resolved_name)
    file = discord.File(fp=io.BytesIO(image_bytes), filename=filename)
    await channel.send(content=f"📊 Tableau View：**{resolved_name}**", file=file)
    return resolved_name


async def resolve_target_channel(bot: commands.Bot) -> discord.abc.Messageable:
    """Resolve the default Discord channel from DISCORD_CHANNEL_ID."""
    raw_channel_id = os.getenv("DISCORD_CHANNEL_ID")
    if not raw_channel_id:
        raise ValueError("請設定環境變數 DISCORD_CHANNEL_ID。")

    channel_id = int(raw_channel_id)
    channel = bot.get_channel(channel_id)
    if channel is None:
        channel = await bot.fetch_channel(channel_id)

    if not isinstance(channel, discord.abc.Messageable):
        raise TypeError(f"頻道 {channel_id} 不支援發送訊息。")
    return channel


_LIVE_SYNC_TASK: Optional["asyncio.Task[None]"] = None
_HOURLY_SNAPSHOT_TASK: Optional["asyncio.Task[None]"] = None


def create_bot(
    once: bool = False,
    view_name: Optional[str] = None,
    view_id: Optional[str] = None,
    filters: Optional[Dict[str, str]] = None,
    table: bool = False,
) -> commands.Bot:
    """Create and configure the Discord bot instance."""
    intents = discord.Intents.default()
    intents.message_content = not once

    bot = commands.Bot(command_prefix="!", intents=intents, connector=_ssl_connector())

    @bot.event
    async def on_ready() -> None:
        global _LIVE_SYNC_TASK, _HOURLY_SNAPSHOT_TASK
        logger.info("Bot 已登入為 %s (ID: %s)", bot.user, bot.user.id if bot.user else "unknown")

        # 長駐模式才需要背景同步；--once 隨即關閉，啟動排程沒有意義。
        # on_ready 在重連時會多次觸發，因此只在任務未在執行時啟動。
        if not once and (_LIVE_SYNC_TASK is None or _LIVE_SYNC_TASK.done()):
            _LIVE_SYNC_TASK = asyncio.create_task(_live_partition_sync_loop())
        if not once and (_HOURLY_SNAPSHOT_TASK is None or _HOURLY_SNAPSHOT_TASK.done()):
            _HOURLY_SNAPSHOT_TASK = asyncio.create_task(_hourly_snapshot_loop())

        send_on_ready = once or os.getenv("SEND_ON_READY", "false").lower() == "true"
        if not send_on_ready:
            return

        try:
            channel = await resolve_target_channel(bot)
            sender = send_table_to_channel if table else send_view_to_channel
            sent_view_name = await sender(
                channel,
                view_id=view_id,
                view_name=view_name,
                filters=filters,
            )
            logger.info(
                "已自動發送 Tableau View '%s' 至頻道 %s",
                sent_view_name,
                os.getenv("DISCORD_CHANNEL_ID"),
            )
        except Exception:
            logger.exception("自動發送 Tableau View 失敗")
        finally:
            if once:
                await bot.close()

    async def require_owner_approval(ctx, action: str) -> bool:
        """Write/execute actions need owner approval. Read queries do not."""
        load_dotenv(override=True)  # pick up OWNER_DISCORD_ID added after startup
        owner_id = os.getenv("OWNER_DISCORD_ID", "").strip()
        if not owner_id:
            await ctx.send(
                "⚠️ 尚未設定 OWNER_DISCORD_ID，寫入/執行功能已停用。\n"
                f"觸發者（{ctx.author}）的 ID 是 `{ctx.author.id}`。"
                "確認這是你本人後，把下面這行加進 .env 再重啟 bot：\n"
                f"```\nOWNER_DISCORD_ID={ctx.author.id}\n```"
            )
            return False
        if str(ctx.author.id) != owner_id:
            await ctx.send("⛔ 只有擁有者可以執行寫入/產影片功能。")
            return False
        await ctx.send(
            f"🔐 核准請求：{action}\n請在 60 秒內回覆「核准」才會執行，其他回覆或逾時取消。"
        )

        def check(m):
            # Ignore other bot commands so they don't accidentally cancel approval.
            return (
                m.author.id == ctx.author.id
                and m.channel.id == ctx.channel.id
                and not m.content.strip().startswith("!")
            )

        try:
            reply = await bot.wait_for("message", check=check, timeout=60)
        except Exception:
            await ctx.send("⏰ 核准逾時，已取消。")
            return False
        if reply.content.strip() != "核准":
            await ctx.send("已取消。")
            return False
        return True

    @bot.command(name="myid", help="顯示自己的 Discord 使用者 ID（設定 OWNER_DISCORD_ID 用）")
    async def myid_command(ctx: commands.Context) -> None:
        await ctx.send(f"{ctx.author} 的 Discord 使用者 ID：`{ctx.author.id}`")

    @bot.command(name="video", help="用 LocModel 產影片（需擁有者核准）。用法: !video 描述")
    async def video_command(
        ctx: commands.Context, *, prompt: str = "a cat running on grass"
    ) -> None:
        if not await require_owner_approval(ctx, f"用 LocModel 產影片：{prompt}"):
            return
        await ctx.send("🎬 已核准，開始呼叫 LocModel 產影片，CPU 渲染可能要很久...")
        try:
            bot_dir = os.path.dirname(os.path.abspath(__file__))
            proc = await asyncio.create_subprocess_exec(
                sys.executable,
                os.path.join(bot_dir, "gen_video.py"),
                prompt,
                cwd=bot_dir,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
            )
            out, _ = await proc.communicate()
            text = out.decode(errors="replace")[-1500:]
            await ctx.send(f"產影片結束 (exit={proc.returncode})：\n```\n{text}\n```")
        except Exception as exc:
            await ctx.send(f"❌ 產影片失敗：{exc}")

    @bot.command(
        name="tableau", help="擷取指定 Tableau View 並發送到目前頻道。用法: !tableau [View名稱]"
    )
    async def tableau_command(ctx: commands.Context, *, view_name: Optional[str] = None) -> None:
        async with ctx.typing():
            try:
                await send_view_to_channel(ctx.channel, view_name=view_name)
            except Exception as exc:
                logger.exception("擷取 Tableau View 失敗")
                await ctx.send(f"❌ 擷取 Tableau View 失敗：{exc}")

    @bot.command(
        name="push",
        help="擷取指定 Tableau View 並發送到設定的 DISCORD_CHANNEL_ID 頻道。用法: !push [View名稱]",
    )
    async def push_command(ctx: commands.Context, *, view_name: Optional[str] = None) -> None:
        async with ctx.typing():
            try:
                channel = await resolve_target_channel(bot)
                resolved_name = await send_view_to_channel(channel, view_name=view_name)
                if getattr(channel, "id", None) != ctx.channel.id:
                    await ctx.send(f"✅ 已將 **{resolved_name}** 發送至指定頻道 <#{channel.id}>。")
            except Exception as exc:
                logger.exception("發送 Tableau View 至指定頻道失敗")
                await ctx.send(f"❌ 發送失敗：{exc}")

    @bot.command(
        name="rtp", help="查詢 Xin星城 遊戲 RTP 原始資料表格。用法: !rtp [gameID，例如 0068]"
    )
    async def rtp_command(ctx: commands.Context, game_id: Optional[str] = None) -> None:
        async with ctx.typing():
            try:
                filters = {"gameID": game_id.strip()} if game_id else None
                await send_table_to_channel(
                    ctx.channel,
                    view_id="701ba066-b7ce-486e-9695-2e1c203cb650",
                    filters=filters,
                )
            except Exception as exc:
                logger.exception("查詢 RTP 失敗")
                await ctx.send(f"❌ 查詢 RTP 失敗：{exc}")

    @bot.event
    async def on_message(message: discord.Message) -> None:
        if message.author.bot:
            return

        if bot.user and bot.user in message.mentions:
            clean_text = re.sub(rf"<@!?{bot.user.id}>", "", message.content).strip()
            if not clean_text:
                await message.channel.send("請問要查詢什麼 Tableau 報表或遊戲 RTP？")
            else:
                async with message.channel.typing():
                    try:
                        await send_ai_query_to_channel(message.channel, clean_text)
                        await bot.process_commands(message)
                        return
                    except Exception:
                        logger.exception("AI 查詢失敗，改用舊解析")
                    try:
                        parsed = await parse_natural_language_request(clean_text)
                        reply = parsed.get("reply") or (
                            "收到，正在為您查詢。"
                            if parsed.get("can_do")
                            else "目前無法處理此請求。"
                        )
                        await message.channel.send(reply)

                        if parsed.get("can_do"):
                            filters: Dict[str, str] = {}
                            if parsed.get("game_id"):
                                filters["gameID"] = str(parsed["game_id"]).strip()
                            if parsed.get("agent"):
                                agent_value = str(parsed["agent"]).strip()
                                agent_value = {
                                    "Xin星城": "xinstar",
                                    "星城": "xinstar",
                                    "xinstart": "xinstar",
                                }.get(agent_value, agent_value)
                                filters["masterAgent"] = agent_value

                            if parsed.get("mode") == "game_ranking":
                                await send_game_ranking_to_channel(
                                    message.channel,
                                    agent=parsed.get("agent"),
                                    dates=parsed.get("dates"),
                                )
                            elif parsed.get("mode") == "agents_compare":
                                await send_agents_compare_to_channel(
                                    message.channel,
                                    dates=parsed.get("dates"),
                                )
                            elif parsed.get("mode") == "image":
                                await send_view_to_channel(
                                    message.channel,
                                    view_id=parsed.get("view_id"),
                                    view_name=parsed.get("view_name"),
                                    filters=filters or None,
                                )
                            else:
                                await send_table_to_channel(
                                    message.channel,
                                    view_id=parsed.get("view_id"),
                                    view_name=parsed.get("view_name"),
                                    filters=filters or None,
                                    dates=parsed.get("dates"),
                                )
                    except Exception as exc:
                        logger.exception("自然語言處理失敗")
                        await message.channel.send(f"❌ 處理失敗：{exc}")

        await bot.process_commands(message)

    return bot


def main() -> None:
    parser = argparse.ArgumentParser(description="Tableau to Discord Image Bot")
    parser.add_argument(
        "--once",
        action="store_true",
        help="啟動後發送一次預設 View 到 DISCORD_CHANNEL_ID 並結束程式",
    )
    parser.add_argument(
        "--view",
        type=str,
        default=None,
        help="指定要發送的 Tableau View 名稱（搭配 --once 或 SEND_ON_READY=true 使用）",
    )
    parser.add_argument(
        "--view-id",
        type=str,
        default=None,
        help="指定要發送的 Tableau View ID（搭配 --once 或 SEND_ON_READY=true 使用）",
    )
    parser.add_argument(
        "--filter",
        action="append",
        default=[],
        help="Tableau View 篩選條件（格式：欄位=值，可重複指定）",
    )
    parser.add_argument(
        "--table",
        action="store_true",
        help="改為讀取 CSV 原始資料並以文字表格發送（不傳圖片）",
    )
    args = parser.parse_args()

    filters: Dict[str, str] = {}
    for item in args.filter:
        if "=" not in item:
            raise ValueError(f"無效的 --filter 格式 '{item}'，請使用 '欄位=值'。")
        key, value = item.split("=", 1)
        filters[key.strip()] = value.strip()

    discord_token = os.getenv("DISCORD_BOT_TOKEN")
    if not discord_token:
        raise ValueError("請設定環境變數 DISCORD_BOT_TOKEN。")

    # aiohttp TCPConnector 必須在 event loop 裡建立，否則會 RuntimeError:
    # no running event loop。所以 bot 要在 async runner 裡建立再啟動。
    async def _run() -> None:
        bot = create_bot(
            once=args.once,
            view_name=args.view,
            view_id=args.view_id,
            filters=filters or None,
            table=args.table,
        )
        async with bot:
            await bot.start(discord_token)

    asyncio.run(_run())


if __name__ == "__main__":
    main()
