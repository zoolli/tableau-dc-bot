"""List cg datasources matching xinstar/mabu/xin/goodroad and their fields.

Read-only. Uses REST datasources list + Metadata GraphQL if available.
Prints no secret.
"""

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

auth = TSC.PersonalAccessTokenAuth(token_name, token_value, site_id=site_id)
server = TSC.Server(server_url, use_server_version=True)

with server.auth.sign_in(auth):
    print("sign_in OK")
    datasources = list(TSC.Pager(server.datasources))
    print(f"datasources={len(datasources)}")
    for ds in datasources:
        hay = f"{ds.name} {ds.project_name or ''}".lower()
        if any(k in hay for k in ["xinstar", "mabu", "xin", "goodroad"]):
            print(
                f"- {ds.name} project={ds.project_name} id={ds.id} type={getattr(ds, 'datasource_type', '')}"
            )

    # Metadata API: fields of xinstarData
    token = server.auth_token
    site_luid = server.site_id
    query = """
    query {
      publishedDatasources(filter: {name: "xinstarData"}) {
        name
        fields {
          name
          __typename
          ... on ColumnField { dataType role }
          ... on CalculatedField { dataType role }
        }
      }
    }
    """
    url = f"{server_url}/api/metadata/graphql"
    resp = requests.post(
        url,
        json={"query": query},
        headers={"X-Tableau-Auth": token, "Content-Type": "application/json"},
        timeout=30,
    )
    print(f"\nMetadata GraphQL status={resp.status_code}")
    print(resp.text[:4000])
