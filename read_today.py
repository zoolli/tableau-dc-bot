"""Read today's XIN-星城 data via Tableau PAT token (same auth as bot.py).

Run inside tableau-dc-bot so .env is loaded:
    python read_today.py            # print only
    python read_today.py --discord  # print + send result to Discord channel

Uses DISCORD_BOT_TOKEN / DISCORD_CHANNEL_ID from .env when --discord.
Never prints Tableau token/secret or Discord token.
"""

import argparse
import asyncio
import csv
import io
import os
import sys
from datetime import datetime, timedelta

import tableauserverclient as TSC
from dotenv import load_dotenv

load_dotenv()

parser = argparse.ArgumentParser()
parser.add_argument("--discord", action="store_true", help="also send result to Discord")
parser.add_argument("--start", default=None, help="start date MM/DD/YYYY, default today")
parser.add_argument("--end", default=None, help="end date MM/DD/YYYY, default today")
parser.add_argument(
    "--agent",
    action="append",
    default=[],
    help="總代理 value, repeatable; if omitted, also fetch 遊戲大排表 to discover agents",
)
args = parser.parse_args()

server_url = os.getenv("TABLEAU_SERVER_URL")
site_id = os.getenv("TABLEAU_SITE_ID", "")
token_name = os.getenv("TABLEAU_TOKEN_NAME")
token_value = os.getenv("TABLEAU_TOKEN_VALUE")

if not server_url or not token_name or not token_value:
    sys.exit("缺少 TABLEAU_SERVER_URL / TABLEAU_TOKEN_NAME / TABLEAU_TOKEN_VALUE，請檢查 .env")

lines = [f"server={server_url} site_id={site_id or '(default)'} token_name={token_name}"]

auth = TSC.PersonalAccessTokenAuth(
    token_name=token_name,
    personal_access_token=token_value,
    site_id=site_id,
)
server = TSC.Server(server_url, use_server_version=True)

now = datetime.now()
start_dt = (
    datetime.strptime(args.start, "%m/%d/%Y")
    if args.start
    else now.replace(hour=0, minute=0, second=0, microsecond=0)
)
end_dt = datetime.strptime(args.end, "%m/%d/%Y") if args.end else now
DATES = []
d = start_dt
while d.date() <= end_dt.date():
    DATES.append(d.strftime("%m/%d/%Y"))
    d += timedelta(days=1)
TODAY = DATES[-1]
lines.append(f"時間範圍：{start_dt:%Y-%m-%d %H:%M} ～ {end_dt:%Y-%m-%d %H:%M} (Asia/Taipei)")
lines.append(f"日期篩選 時間_={', '.join(DATES)}")
lines.append(f"執行時間：{now:%Y-%m-%d %H:%M:%S} (Asia/Taipei)")
TARGETS = [
    ("Overall: 整體", "701ba066-b7ce-486e-9695-2e1c203cb650"),
    ("日告警儀表板 -星城", "719d146b-7951-4ec7-be06-b089c1ac1535"),
    ("小時告警儀表板-星城", "5cce05a4-a49b-4423-826f-3e7d9324c419"),
]
AGENTS = args.agent or [None]  # None = no agent filter (all agents combined)
lines.append(f"總代理篩選：{', '.join(args.agent) if args.agent else '(未指定，全部合計；)'}")

with server.auth.sign_in(auth):
    lines.append("sign_in OK")
    for name, view_id in TARGETS:
        lines.append(f"\n=== {name} ({view_id}) ===")
        try:
            view = server.views.get_by_id(view_id)
        except Exception as exc:
            lines.append(f"get_by_id failed: {exc}")
            continue
        lines.append(f"view.name={view.name}")
        for date_str in DATES:
            for agent in AGENTS:
                lines.append(f"-- 日期 {date_str} 總代理 {agent or '(全部)'} --")
                try:
                    options = TSC.CSVRequestOptions(maxage=1)
                    options.vf("時間_", date_str)
                    if agent:
                        options.vf("masterAgent", agent)
                    server.views.populate_csv(view, options)
                    text = b"".join(view.csv).decode("utf-8-sig", errors="replace")
                    rows = [r for r in csv.reader(io.StringIO(text)) if any(c.strip() for c in r)]
                    lines.append(f"csv rows={len(rows)}")
                    for row in rows[:40]:
                        lines.append(" | ".join(row))
                except Exception as exc:
                    lines.append(f"populate_csv failed: {exc}")

result = "\n".join(lines)
print(result)

if args.discord:
    import discord

    discord_token = os.getenv("DISCORD_BOT_TOKEN")
    channel_id = os.getenv("DISCORD_CHANNEL_ID")
    if not discord_token or not channel_id:
        sys.exit("缺少 DISCORD_BOT_TOKEN / DISCORD_CHANNEL_ID，無法回傳 DC")

    async def send_to_discord() -> None:
        intents = discord.Intents.default()
        connector = None
        try:
            import ssl

            import aiohttp
            import certifi

            connector = aiohttp.TCPConnector(ssl=ssl.create_default_context(cafile=certifi.where()))
        except Exception:
            connector = None
        client = discord.Client(intents=intents, connector=connector)

        @client.event
        async def on_ready() -> None:
            try:
                channel = client.get_channel(int(channel_id)) or await client.fetch_channel(
                    int(channel_id)
                )
                text = result if len(result) <= 1900 else result[:1900] + "\n...（截斷）"
                await channel.send(
                    f"📊 XIN-星城 {start_dt:%Y-%m-%d} ～ {end_dt:%Y-%m-%d}\n```\n{text}\n```"
                )
                print("sent to Discord OK")
            finally:
                await client.close()

        await client.start(discord_token)

    asyncio.run(send_to_discord())
