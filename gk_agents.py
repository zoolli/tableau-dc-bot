"""Inspect [GK] 0_概觀_遊戲 workbook views and masterAgent values. Read-only."""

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
GK_WORKBOOK_ID = "9894b2ff-0dcc-4566-88ec-d4f384affa34"  # [GK] 0_概觀_遊戲, project GK 測試站
print(f"server={server_url} site_id={site_id} 日期={today} GK workbook={GK_WORKBOOK_ID}")

auth = TSC.PersonalAccessTokenAuth(token_name, token_value, site_id=site_id)
server = TSC.Server(server_url, use_server_version=True)

with server.auth.sign_in(auth):
    print("sign_in OK")
    workbook = server.workbooks.get_by_id(GK_WORKBOOK_ID)
    server.workbooks.populate_views(workbook)
    print(f"workbook={workbook.name} views={len(workbook.views)}")
    for v in workbook.views:
        print(f"- {v.name} id={v.id}")

    print("\n--- 各 view CSV 欄位與 masterAgent 值 ---")
    for v in workbook.views:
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
                if col.strip().lower() in {"masteragent", "agent", "source"}:
                    values = sorted({r[idx] for r in rows[1:] if len(r) > idx and r[idx].strip()})
                    print(f"  欄位 {col} 的值: {values[:100]}")
            for row in rows[1:6]:
                print("  " + " | ".join(row))
        except Exception as exc:
            print(f"{v.name}: failed: {exc}")
