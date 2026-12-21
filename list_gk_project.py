"""List cg GK project workbooks/datasources and masterAgent values."""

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

now = datetime.now()
today = now.strftime("%Y-%m-%d")
print(f"時間範圍：{today} 00:00 ～ {now:%H:%M} (Asia/Taipei) site={site_id}")
auth = TSC.PersonalAccessTokenAuth(token_name, token_value, site_id=site_id)
server = TSC.Server(server_url, use_server_version=True)

with server.auth.sign_in(auth):
    print("sign_in OK")
    projects = list(TSC.Pager(server.projects))
    for p in projects:
        if "gk" in p.name.lower():
            print(f"PROJECT {p.name} id={p.id} parent={getattr(p, 'parent_id', '')}")
    workbooks = list(TSC.Pager(server.workbooks))
    for wb in workbooks:
        if "gk" in f"{wb.name} {wb.project_name or ''}".lower():
            print(f"WB {wb.name} project={wb.project_name} id={wb.id}")
    datasources = list(TSC.Pager(server.datasources))
    print(f"datasources={len(datasources)}")
    headers = {"X-Tableau-Auth": server.auth_token, "Content-Type": "application/json"}
    for ds in datasources:
        print(f"DS {ds.name} project={ds.project_name} id={ds.id}")
        if "gk" in ds.name.lower() or "data" in ds.name.lower():
            for fields in [
                [{"fieldCaption": "masterAgent"}],
                [
                    {"fieldCaption": "masterAgent"},
                    {"fieldCaption": "totalBet", "function": "SUM"},
                    {"fieldCaption": "totalWinlose", "function": "SUM"},
                    {"fieldCaption": "Round", "function": "SUM"},
                    {"fieldCaption": "memberID", "function": "COUNTD"},
                ],
            ]:
                payload = {
                    "datasource": {"datasourceLuid": ds.id},
                    "query": {
                        "fields": fields,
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
                print(f"  query status={resp.status_code} {resp.text[:3000]}")
