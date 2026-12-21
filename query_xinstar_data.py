"""Read xinstarData metadata via VizQL Data Service. Read-only, no secret printed."""

import os
import sys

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

DS_ID = "ed19ec5e-ebda-4052-ba1b-f3b1b5133ed8"  # xinstarData, cg XIN
auth = TSC.PersonalAccessTokenAuth(token_name, token_value, site_id=site_id)
server = TSC.Server(server_url, use_server_version=True)

with server.auth.sign_in(auth):
    print("sign_in OK")
    headers = {"X-Tableau-Auth": server.auth_token, "Content-Type": "application/json"}
    for path, payload in [
        ("/api/v1/vizql-data-service/read-metadata", {"datasource": {"datasourceLuid": DS_ID}}),
    ]:
        resp = requests.post(server_url + path, json=payload, headers=headers, timeout=60)
        print(path, "status=", resp.status_code)
        print(resp.text[:8000])
