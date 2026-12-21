"""Find the correct 總代理 filter field name for Overall: 整體.

For each candidate field name, filter with a bogus value.
If numbers become empty/different, that field name is real.
If numbers stay identical, Tableau ignored that field.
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
print(f"時間範圍：{today} 00:00 ～ now (Asia/Taipei) 日期篩選 時間_={today}")

CANDIDATES = [
    "總代理",
    "MasterAgent",
    "masterAgent",
    "Master Agent",
    "agent",
    "Agent",
    "總代理名稱",
    "代理",
    "source",
    "Source",
    "平台",
    "渠道",
    "master_agent",
    "agentName",
    "AgentName",
]
VIEW_ID = "701ba066-b7ce-486e-9695-2e1c203cb650"  # Overall: 整體

auth = TSC.PersonalAccessTokenAuth(token_name, token_value, site_id=site_id)
server = TSC.Server(server_url, use_server_version=True)


def fetch(field=None, value=None):
    view = server.views.get_by_id(VIEW_ID)
    options = TSC.CSVRequestOptions(maxage=1)
    options.vf("時間_", today)
    if field:
        options.vf(field, value)
    server.views.populate_csv(view, options)
    text = b"".join(view.csv).decode("utf-8-sig", errors="replace")
    rows = [r for r in csv.reader(io.StringIO(text)) if any(c.strip() for c in r)]
    rev = next((r[1] for r in rows if len(r) > 1 and r[0] == "營收*"), "(無營收列)")
    return len(rows), rev


with server.auth.sign_in(auth):
    print("sign_in OK")
    base_rows, base_rev = fetch()
    print(f"baseline (no agent filter): rows={base_rows} 營收*={base_rev}")
    for field in CANDIDATES:
        try:
            rows, rev = fetch(field, "__bogus_test__")
            verdict = (
                "← 篩選有生效（數字變了）" if (rows, rev) != (base_rows, base_rev) else "被忽略"
            )
            print(f"field={field!r}: rows={rows} 營收*={rev} {verdict}")
        except Exception as exc:
            print(f"field={field!r}: failed: {exc}")
