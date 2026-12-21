"""Find mabu星城 / Xin / goodroad workbooks and today's Overall data.

Lists cg workbooks whose name/project matches mabu, xin, goodroad,
then fetches each workbook's Overall view today, no agent filter and
with candidate masterAgent values. Read-only, prints no secret.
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
print(f"時間範圍：{now:%Y-%m-%d} 00:00 ～ {now:%H:%M} (Asia/Taipei) 日期篩選 時間_={today}")

KEYWORDS = ["mabu", "xin", "goodroad", "星城"]
CANDIDATES = [None, "xinstar", "mabu", "goodroad", "xin", "__bogus_test__"]

auth = TSC.PersonalAccessTokenAuth(token_name, token_value, site_id=site_id)
server = TSC.Server(server_url, use_server_version=True)


def fetch(view, agent=None, field="masterAgent"):
    options = TSC.CSVRequestOptions(maxage=1)
    options.vf("時間_", today)
    if agent:
        options.vf(field, agent)
    server.views.populate_csv(view, options)
    text = b"".join(view.csv).decode("utf-8-sig", errors="replace")
    rows = [r for r in csv.reader(io.StringIO(text)) if any(c.strip() for c in r)]
    measures = {r[0].strip(): r[1].strip() for r in rows[1:] if len(r) > 1}
    return rows, measures


with server.auth.sign_in(auth):
    print("sign_in OK")
    workbooks = list(TSC.Pager(server.workbooks))
    print(f"workbooks={len(workbooks)}")
    matched = []
    for wb in workbooks:
        hay = f"{wb.name} {wb.project_name or ''}".lower()
        if any(k in hay for k in KEYWORDS):
            matched.append(wb)
            print(f"- {wb.name} project={wb.project_name} id={wb.id}")
    for wb in matched:
        if "測試" in (wb.project_name or "") or "demo" in wb.name.lower():
            print(f"\n[{wb.name}] 測試站，略過正式比較")
            continue
        server.workbooks.populate_views(wb)
        overalls = [v for v in wb.views if "overall" in v.name.lower() and "整體" in v.name]
        if not overalls:
            overalls = [v for v in wb.views if "overall" in v.name.lower()][:1]
        for view in overalls:
            print(f"\n=== {wb.name} / {view.name} id={view.id} ===")
            for agent in CANDIDATES:
                try:
                    rows, m = fetch(view, agent)
                except Exception as exc:
                    print(f"masterAgent={agent or '(全部)'}: failed: {exc}")
                    continue
                print(
                    f"masterAgent={agent or '(全部)'}: rows={len(rows)} "
                    f"營收*={m.get('營收*', '(無)')} 機率={m.get('機率', '(無)')} "
                    f"人數={m.get('人數', m.get('☻人數', '(無)'))} Round={m.get('Round', '(無)')} "
                    f"單局押注={m.get('單局押注', '(無)')}"
                )
