"""List xinstarData field names, then query today by agentID/source."""

import os
import sys
from datetime import datetime

import requests
import tableauserverclient as TSC
from dotenv import load_dotenv

load_dotenv()
server_url = os.getenv("TABLEAU_SERVER_URL")
site_id = os.getenv("TABLEAU_SITE_ID", "")
token_name = os.getenv("TABLEAU_TOKEN_NAME")
token_value = os.getenv("TABLEAU_TOKEN_VALUE")
if not server_url or not token_name or not token_value:
    sys.exit("缺少環境變數")

DS_ID = "ed19ec5e-ebda-4052-ba1b-f3b1b5133ed8"
now = datetime.now()
print(f"時間範圍：{now:%Y-%m-%d} 00:00 ～ {now:%H:%M} (Asia/Taipei)")
auth = TSC.PersonalAccessTokenAuth(token_name, token_value, site_id=site_id)
server = TSC.Server(server_url, use_server_version=True)

with server.auth.sign_in(auth):
    print("sign_in OK")
    headers = {"X-Tableau-Auth": server.auth_token, "Content-Type": "application/json"}
    resp = requests.post(
        server_url + "/api/v1/vizql-data-service/read-metadata",
        json={"datasource": {"datasourceLuid": DS_ID}},
        headers=headers,
        timeout=60,
    )
    fields = resp.json().get("data", [])
    print("欄位清單：")
    for f in fields:
        print(f"- {f.get('fieldCaption')} ({f.get('dataType')}/{f.get('fieldRole')})")

    captions = {f.get("fieldCaption") for f in fields}
    query_fields = []
    for cap in ["agentID", "source", "dayTime"]:
        if cap in captions:
            query_fields.append({"fieldCaption": cap})
    for cap in ["totalWinlose", "totalBet", "totalWin", "局數", "Round", "rounds"]:
        if cap in captions:
            query_fields.append({"fieldCaption": cap, "function": "SUM"})
    payload = {
        "datasource": {"datasourceLuid": DS_ID},
        "query": {
            "fields": query_fields,
            "filters": [
                {
                    "field": {"fieldCaption": "dayTime"},
                    "filterType": "SET",
                    "values": [now.strftime("%Y-%m-%d")],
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
    print("\nquery status=", resp.status_code)
    print(resp.text[:8000])
