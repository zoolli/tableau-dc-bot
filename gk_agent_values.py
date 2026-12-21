"""Test candidate GK masterAgent values against [GK] Overall view. Read-only."""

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
VIEW_ID = "9eed77eb-83aa-4ec8-b45e-84ceeb4d1155"  # [GK] Overall: 整體
CANDIDATES = [
    None,
    "__bogus_test__",
    "dzwgame",
    "ace8866",
    "jzcom88",
    "dzwgameagent",
    "ace8866agent",
    "jzcom88agent",
    "gk",
    "GK",
    "xinstar",
]
print(f"GK Overall 日期={today} 時間範圍={today} 00:00～now (Asia/Taipei)")

auth = TSC.PersonalAccessTokenAuth(token_name, token_value, site_id=site_id)
server = TSC.Server(server_url, use_server_version=True)


def fetch(agent):
    view = server.views.get_by_id(VIEW_ID)
    options = TSC.CSVRequestOptions(maxage=1)
    options.vf("時間_", today)
    if agent:
        options.vf("masterAgent", agent)
    server.views.populate_csv(view, options)
    text = b"".join(view.csv).decode("utf-8-sig", errors="replace")
    rows = [r for r in csv.reader(io.StringIO(text)) if any(c.strip() for c in r)]
    measures = {r[0]: r[1] for r in rows[1:] if len(r) > 1}
    return (
        len(rows),
        measures.get("營收*", "(無)"),
        measures.get("☻人數", measures.get("人數", "(無)")),
        measures.get("totalBet*", "(無)"),
    )


with server.auth.sign_in(auth):
    print("sign_in OK")
    for agent in CANDIDATES:
        try:
            rows, rev, people, bet = fetch(agent)
            print(
                f"masterAgent={agent or '(全部)'}: rows={rows} 營收*={rev} 人數={people} totalBet*={bet}"
            )
        except Exception as exc:
            print(f"masterAgent={agent}: failed: {exc}")
