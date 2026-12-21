"""Retry formal-site agent discovery in cg XIN project. Read-only.

Lists views in [Xin] / [xinstar] formal workbooks, then tests
masterAgent candidate values against the bot's Overall view.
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

today = datetime.now().strftime("%m/%d/%Y")
print(
    f"server={server_url} site_id={site_id} 日期={today} 時間範圍={today} 00:00～now (Asia/Taipei)"
)

WORKBOOKS = [
    ("[Xin] 0_概觀_遊戲", "cd32bc2d-ac36-4474-b19b-97dc167e4a70"),
    ("[xinstar] 0_概觀_遊戲", "23715f33-7b7d-491c-9350-4ca0896475c0"),
]
OVERALL_VIEW_ID = "e48b2d9c-7725-4efa-9200-665b6b6778c5"  # [Xin] Overall, formal
CANDIDATES = [
    None,
    "__bogus_test__",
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
    "dzwgame",
    "ace8866",
    "jzcom88",
    "gk",
    "GK",
    "wgcasino",
    "wukongdemo",
    "xin",
    "Xin",
]

auth = TSC.PersonalAccessTokenAuth(token_name, token_value, site_id=site_id)
server = TSC.Server(server_url, use_server_version=True)


def fetch_overall(agent):
    view = server.views.get_by_id(OVERALL_VIEW_ID)
    options = TSC.CSVRequestOptions(maxage=1)
    options.vf("時間_", today)
    if agent:
        options.vf("masterAgent", agent)
    server.views.populate_csv(view, options)
    text = b"".join(view.csv).decode("utf-8-sig", errors="replace")
    rows = [r for r in csv.reader(io.StringIO(text)) if any(c.strip() for c in r)]
    measures = {r[0]: r[1] for r in rows[1:] if len(r) > 1}
    return view, len(rows), measures


with server.auth.sign_in(auth):
    print("sign_in OK")
    for name, wb_id in WORKBOOKS:
        try:
            wb = server.workbooks.get_by_id(wb_id)
            server.workbooks.populate_views(wb)
            print(f"\n{name} project={getattr(wb, 'project_name', '')} views={len(wb.views)}")
            for v in wb.views:
                mark = " ← bot Overall" if v.id == OVERALL_VIEW_ID else ""
                print(f"- {v.name} id={v.id}{mark}")
        except Exception as exc:
            print(f"{name}: failed: {exc}")

    print("\n--- Overall masterAgent 候選值測試（正式站 XIN）---")
    for agent in CANDIDATES:
        try:
            view, rows, m = fetch_overall(agent)
            print(
                f"masterAgent={agent or '(全部)'}: rows={rows} "
                f"營收*={m.get('營收*', '(無)')} 機率={m.get('機率', '(無)')} "
                f"人數={m.get('人數', '(無)')} Round={m.get('Round', '(無)')}"
            )
        except Exception as exc:
            print(f"masterAgent={agent}: failed: {exc}")
