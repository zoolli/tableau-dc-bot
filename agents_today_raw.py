"""Today per masterAgent from raw datasources (cg xinstarData + championgame if configured)."""

import os
from datetime import datetime

import requests
import tableauserverclient as TSC
from dotenv import load_dotenv

load_dotenv()
now = datetime.now()
today = now.strftime("%Y-%m-%d")
print(f"時間範圍：{today} 00:00 ～ {now:%H:%M} (Asia/Taipei)")


def query_ds(server_url, site_id, token_name, token_value, ds_id, label):
    auth = TSC.PersonalAccessTokenAuth(token_name, token_value, site_id=site_id)
    server = TSC.Server(server_url, use_server_version=True)
    with server.auth.sign_in(auth):
        headers = {"X-Tableau-Auth": server.auth_token, "Content-Type": "application/json"}
        payload = {
            "datasource": {"datasourceLuid": ds_id},
            "query": {
                "fields": [
                    {"fieldCaption": "masterAgent"},
                    {"fieldCaption": "totalBet", "function": "SUM"},
                    {"fieldCaption": "totalWinlose", "function": "SUM"},
                    {"fieldCaption": "Round", "function": "SUM"},
                    {"fieldCaption": "memberID", "function": "COUNTD"},
                ],
                "filters": [
                    {
                        "field": {"fieldCaption": "dayTime"},
                        "filterType": "SET",
                        "values": [today],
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
        print(f"\n{label} status={resp.status_code}")
        print(resp.text[:8000])


query_ds(
    os.getenv("TABLEAU_SERVER_URL"),
    os.getenv("TABLEAU_SITE_ID", ""),
    os.getenv("TABLEAU_TOKEN_NAME"),
    os.getenv("TABLEAU_TOKEN_VALUE"),
    "ed19ec5e-ebda-4052-ba1b-f3b1b5133ed8",
    "cg xinstarData",
)

if os.getenv("TABLEAU2_TOKEN_NAME") and os.getenv("TABLEAU2_TOKEN_VALUE"):
    # list championgame datasources first; ids printed for next step
    server_url = os.getenv("TABLEAU2_SERVER_URL", "https://prod-apsoutheast-b.online.tableau.com")
    site_id = os.getenv("TABLEAU2_SITE_ID", "championgame")
    auth = TSC.PersonalAccessTokenAuth(
        os.getenv("TABLEAU2_TOKEN_NAME"), os.getenv("TABLEAU2_TOKEN_VALUE"), site_id=site_id
    )
    server = TSC.Server(server_url, use_server_version=True)
    with server.auth.sign_in(auth):
        print("\nchampiongame sign_in OK")
        for ds in TSC.Pager(server.datasources):
            print(f"DS {ds.name} project={ds.project_name} id={ds.id}")
else:
    print("\nchampiongame 未設定 TABLEAU2_*，GK/MABU/Xin/goodroad 未查")
