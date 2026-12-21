"""Check [Xin] formal workbook views without date filter. Read-only."""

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

VIEWS = [
    ("[Xin] Overall: 整體", "e48b2d9c-7725-4efa-9200-665b6b6778c5"),
    ("[Xin] 數值追蹤(2)", "10a65f98-0d3e-4325-877b-bfa3185a95bc"),
    ("[Xin] wgcasino", "1eb09e46-1c62-4954-9819-eac1078aea92"),
    ("[Xin] wukongdemo", "4fd6fa7f-1af0-4803-944c-451d898c41c1"),
    ("[Xin] 比較: 遊戲*總代", "2274efad-6b54-4097-bf66-919862ca2037"),
]

auth = TSC.PersonalAccessTokenAuth(token_name, token_value, site_id=site_id)
server = TSC.Server(server_url, use_server_version=True)


def fetch(view_id, use_date):
    view = server.views.get_by_id(view_id)
    options = TSC.CSVRequestOptions(maxage=1)
    if use_date:
        options.vf("時間_", today)
    server.views.populate_csv(view, options)
    text = b"".join(view.csv).decode("utf-8-sig", errors="replace")
    return [r for r in csv.reader(io.StringIO(text)) if any(c.strip() for c in r)]


with server.auth.sign_in(auth):
    print("sign_in OK")
    for name, view_id in VIEWS:
        for use_date in (False, True):
            try:
                rows = fetch(view_id, use_date)
                print(f"\n{name} 時間_篩選={'有' if use_date else '無'}: rows={len(rows)}")
                for row in rows[:8]:
                    print(" | ".join(row))
            except Exception as exc:
                print(f"{name} use_date={use_date}: failed: {exc}")
