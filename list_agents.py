"""List GK / agent related views in cg site and look for agent values.

Read-only. Prints workbook/view names matching GK/agent/代理,
and unique values from any masterAgent/agent/source column found.
Never prints secrets.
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
print(f"server={server_url} site_id={site_id} 日期={today}")

auth = TSC.PersonalAccessTokenAuth(token_name, token_value, site_id=site_id)
server = TSC.Server(server_url, use_server_version=True)

KEYWORDS = ["gk", "agent", "代理", "master"]
AGENT_COLS = {"masteragent", "agent", "source", "總代理", "代理"}

with server.auth.sign_in(auth):
    print("sign_in OK")
    workbooks = list(TSC.Pager(server.workbooks.get))
    print(f"\nworkbooks={len(workbooks)}")
    for wb in workbooks:
        print(f"- {wb.name} id={wb.id} project={getattr(wb, 'project_name', '')}")

    views = list(TSC.Pager(server.views.get))
    print(f"\nviews={len(views)}")
    matched = [v for v in views if any(k in v.name.lower() for k in KEYWORDS)]
    print(f"GK/agent/代理 相關 views={len(matched)}")
    for v in matched:
        print(f"- {v.name} id={v.id} workbook_id={v.workbook_id}")

    print("\n--- 檢查相關 view 的 CSV 欄位與代理值 ---")
    for v in matched[:20]:
        try:
            view = server.views.get_by_id(v.id)
            options = TSC.CSVRequestOptions(maxage=1)
            options.vf("時間_", today)
            server.views.populate_csv(view, options)
            text = b"".join(view.csv).decode("utf-8-sig", errors="replace")
            rows = [r for r in csv.reader(io.StringIO(text)) if any(c.strip() for c in r)]
            if not rows:
                print(f"{v.name}: rows=0")
                continue
            header = rows[0]
            print(f"{v.name}: rows={len(rows)} header={header}")
            for idx, col in enumerate(header):
                if col.strip().lower() in AGENT_COLS:
                    values = sorted({r[idx] for r in rows[1:] if len(r) > idx and r[idx].strip()})
                    print(f"  欄位 {col} 的值: {values[:100]}")
        except Exception as exc:
            print(f"{v.name}: failed: {exc}")
