"""Find formal (non-test) GK / Xin workbooks in cg site. Read-only."""

import os
import sys
from collections import Counter

import tableauserverclient as TSC
from dotenv import load_dotenv

load_dotenv()
server_url = os.getenv("TABLEAU_SERVER_URL")
site_id = os.getenv("TABLEAU_SITE_ID", "")
token_name = os.getenv("TABLEAU_TOKEN_NAME")
token_value = os.getenv("TABLEAU_TOKEN_VALUE")
if not server_url or not token_name or not token_value:
    sys.exit("缺少 TABLEAU_SERVER_URL / TABLEAU_TOKEN_NAME / TABLEAU_TOKEN_VALUE")

print(f"server={server_url} site_id={site_id}")
auth = TSC.PersonalAccessTokenAuth(token_name, token_value, site_id=site_id)
server = TSC.Server(server_url, use_server_version=True)

with server.auth.sign_in(auth):
    print("sign_in OK")
    workbooks = list(TSC.Pager(server.workbooks.get))
    print(f"workbooks={len(workbooks)}")
    projects = Counter(getattr(wb, "project_name", "") or "(無專案)" for wb in workbooks)
    print("\n--- 所有專案 ---")
    for name, count in sorted(projects.items()):
        print(f"{name}: {count} 本")
    print("\n--- GK / Xin 相關工作簿 ---")
    for wb in workbooks:
        text = f"{wb.name} {getattr(wb, 'project_name', '')}".lower()
        if "gk" in text or "xin" in text:
            print(f"- {wb.name} id={wb.id} project={getattr(wb, 'project_name', '')}")
