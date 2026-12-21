"""List championgame GK/MABU/XIN workbooks and datasources.

Uses TABLEAU2_* env vars (championgame site). Read-only, no secret printed.
"""

import os
import sys

import tableauserverclient as TSC
from dotenv import load_dotenv

load_dotenv()
server_url = os.getenv("TABLEAU2_SERVER_URL", "https://prod-apsoutheast-b.online.tableau.com")
site_id = os.getenv("TABLEAU2_SITE_ID", "championgame")
token_name = os.getenv("TABLEAU2_TOKEN_NAME")
token_value = os.getenv("TABLEAU2_TOKEN_VALUE")
if not token_name or not token_value:
    sys.exit("缺少 TABLEAU2_TOKEN_NAME / TABLEAU2_TOKEN_VALUE，請先在 .env 設定 championgame 權杖")

auth = TSC.PersonalAccessTokenAuth(token_name, token_value, site_id=site_id)
server = TSC.Server(server_url, use_server_version=True)

with server.auth.sign_in(auth):
    print(f"sign_in OK server={server_url} site={site_id}")
    workbooks = list(TSC.Pager(server.workbooks))
    print(f"workbooks={len(workbooks)}")
    for wb in workbooks:
        hay = f"{wb.name} {wb.project_name or ''}".lower()
        if any(k in hay for k in ["gk", "mabu", "xin", "goodroad"]):
            print(f"WB {wb.name} project={wb.project_name} id={wb.id}")
    datasources = list(TSC.Pager(server.datasources))
    print(f"datasources={len(datasources)}")
    for ds in datasources:
        hay = f"{ds.name} {ds.project_name or ''}".lower()
        if any(k in hay for k in ["gk", "mabu", "xin", "goodroad", "data"]):
            print(f"DS {ds.name} project={ds.project_name} id={ds.id}")
