"""List all cg datasources and distinct masterAgent/agentID in xinstarData."""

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
print(f"執行時間 {now:%Y-%m-%d %H:%M} (Asia/Taipei) site={site_id}")
auth = TSC.PersonalAccessTokenAuth(token_name, token_value, site_id=site_id)
server = TSC.Server(server_url, use_server_version=True)

with server.auth.sign_in(auth):
    print("sign_in OK")
    datasources = list(TSC.Pager(server.datasources))
    print(f"\ncg 資料來源共 {len(datasources)} 個：")
    for ds in datasources:
        print(f"- {ds.name} project={ds.project_name} id={ds.id}")

    headers = {"X-Tableau-Auth": server.auth_token, "Content-Type": "application/json"}
    for ds in datasources:
        payload = {
            "datasource": {"datasourceLuid": ds.id},
            "query": {"fields": [{"fieldCaption": "masterAgent"}]},
        }
        resp = requests.post(
            server_url + "/api/v1/vizql-data-service/query-datasource",
            json=payload,
            headers=headers,
            timeout=120,
        )
        print(f"\n{ds.name} masterAgent distinct status={resp.status_code}")
        print(resp.text[:4000])
