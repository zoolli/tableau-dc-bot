"""Today per online masterAgent: RTP / 營收 / totalBet / 人數 / Round.

Formal cg site only. For each candidate masterAgent, query the
[xinstar] Overall view and the mAgent比較 views are NOT used here;
agents with rows>0 today are reported, sorted by 營收 descending.
Also queries each formal workbook's Overall view total for context.
Read-only, prints no secret.
"""

import csv
import io
import os
import sys
from datetime import datetime

import tableauserverclient as TSC
from dotenv import load_dotenv

load_dotenv()
server_url = os.getenv("TABLEAU_SERVER_URL")
site_id = os.getenv("TABLEAU_SITE_ID", "")
token_name = os.getenv("TABLEAU_TOKEN_NAME")
token_value = os.getenv("TABLEAU_TOKEN_VALUE")
if not server_url or not token_name or not token_value:
    sys.exit("缺少 TABLEAU_SERVER_URL / TABLEAU_TOKEN_NAME / TABLEAU_TOKEN_VALUE")

now = datetime.now()
today = now.strftime("%m/%d/%Y")
print(f"時間範圍：{now:%Y-%m-%d} 00:00 ～ {now:%H:%M} (Asia/Taipei)")
print(f"日期篩選 時間_={today} 站點={site_id} server={server_url}")

# Formal Overall views discovered 2026-12-17; [Xin] returns empty, kept for proof.
OVERALL_VIEWS = [
    ("[xinstar] Overall", "701ba066-b7ce-486e-9695-2e1c203cb650"),
    ("[Xin] Overall", "e48b2d9c-7725-4efa-9200-665b6b6778c5"),
]
AGENTS = [
    "xinstar",
    "jinheya",
    "mmbmh01",
    "ntccny",
    "ntcmmk",
    "ntcphp",
    "ntcthb8",
    "ntcusd",
    "ntcvnd",
    "sscssc",
    "wgcasino",
    "wukongdemo",
    "dzwgame",
    "ace8866",
    "jzcom88",
]

auth = TSC.PersonalAccessTokenAuth(token_name, token_value, site_id=site_id)
server = TSC.Server(server_url, use_server_version=True)


def fetch(view_id, agent=None, field="masterAgent"):
    view = server.views.get_by_id(view_id)
    options = TSC.CSVRequestOptions(maxage=1)
    options.vf("時間_", today)
    if agent:
        options.vf(field, agent)
    server.views.populate_csv(view, options)
    text = b"".join(view.csv).decode("utf-8-sig", errors="replace")
    rows = [r for r in csv.reader(io.StringIO(text)) if any(c.strip() for c in r)]
    measures = {r[0].strip(): r[1].strip() for r in rows[1:] if len(r) > 1}
    return len(rows), measures


def num(measures, *names):
    for name in names:
        if name in measures:
            try:
                return float(measures[name].replace(",", "").replace("$", "").replace("%", ""))
            except ValueError:
                return None
    return None


with server.auth.sign_in(auth):
    print("sign_in OK")
    for view_name, view_id in OVERALL_VIEWS:
        print(f"\n=== {view_name} 總代理比較 ===")
        # bogus control proves filter field works on this view
        try:
            rows, _ = fetch(view_id, "__bogus_test__")
            print(f"對照 masterAgent=__bogus_test__: rows={rows}（0 列代表篩選有生效）")
        except Exception as exc:
            print(f"對照組 failed: {exc}")
        results = []
        for agent in [None] + AGENTS:
            try:
                rows, m = fetch(view_id, agent)
            except Exception as exc:
                print(f"{agent or '(全部)'}: failed: {exc}")
                continue
            if rows <= 1:
                continue
            results.append(
                (
                    agent or "(全部合計)",
                    num(m, "機率", "RTP"),
                    num(m, "營收*", "營收", "$營收"),
                    num(m, "totalBet*", "totalBet", "總押注"),
                    num(m, "人數", "☻人數"),
                    num(m, "Round", "局數"),
                    m,
                )
            )
        results.sort(key=lambda x: (x[2] is None, -(x[2] or 0)))
        print("總代理 | RTP(機率) | 總營收* | 總押注 totalBet* | 人數 | 局數 Round")
        for agent, rtp, rev, bet, people, rounds, _m in results:
            print(
                f"{agent} | {rtp if rtp is not None else '(報表未顯示)'} | "
                f"{rev if rev is not None else '(報表未顯示)'} | "
                f"{bet if bet is not None else '(報表未顯示)'} | "
                f"{people if people is not None else '(報表未顯示)'} | "
                f"{rounds if rounds is not None else '(報表未顯示)'}"
            )
        if not results:
            print("(今天無任何代理有資料，或此工作簿回傳空資料)")
