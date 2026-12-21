"""Test capital-M MasterAgent filter on [Xin] formal Overall. Read-only.

Why: the [Xin] Overall image (2026-12-17) shows the filter labelled
"MasterAgent" (capital M, capital A) with nothing selected, and every
section blank. Earlier CSV tests only sent vf_masterAgent (lowercase),
which is the field name in the [xinstar] workbook, not necessarily in
[Xin]. If [Xin] requires a MasterAgent selection, an empty selection
returns 0 rows -- so GK agents cannot be ruled out yet.

This script tests, on [Xin] Overall: 整體:
  1. no agent filter (control, was 0 rows)
  2. vf_masterAgent=xinstar (control, was 0 rows)
  3. vf_MasterAgent=<candidate> for each candidate, incl. a bogus value
     (bogus must return 0 rows if the field is really being applied)
No date filter is sent: the dashboard's own createTime default starts
2026/12/01, so a working agent filter should return month-to-date rows.
If vf_MasterAgent=xinstar returns rows, it also saves an image of the
dashboard with that filter applied.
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

today = datetime.now().strftime("%m/%d/%Y")
print(
    f"server={server_url} site_id={site_id} 日期={today} 範圍=報表預設 createTime (2026/12/01 起)"
)

OVERALL_VIEW_ID = "e48b2d9c-7725-4efa-9200-665b6b6778c5"  # [Xin] Overall: 整體, cg XIN project
CANDIDATES = [
    "__bogus_test__",
    "xinstar",
    "wgcasino",
    "wukongdemo",
    "gk",
    "GK",
    "jinheya",
    "mmbmh01",
    "ntccny",
    "ntcmmk",
    "ntcphp",
    "ntcthb8",
    "ntcusd",
    "ntcvnd",
    "sscssc",
    "dzwgame",
    "ace8866",
    "jzcom88",
    "xin",
    "Xin",
]

auth = TSC.PersonalAccessTokenAuth(token_name, token_value, site_id=site_id)
server = TSC.Server(server_url, use_server_version=True)


def fetch_csv(field, agent):
    view = server.views.get_by_id(OVERALL_VIEW_ID)
    options = TSC.CSVRequestOptions(maxage=1)
    if field and agent:
        options.vf(field, agent)
    server.views.populate_csv(view, options)
    text = b"".join(view.csv).decode("utf-8-sig", errors="replace")
    rows = [r for r in csv.reader(io.StringIO(text)) if any(c.strip() for c in r)]
    measures = {r[0]: r[1] for r in rows[1:] if len(r) > 1}
    return len(rows), measures


def report(label, field, agent):
    try:
        rows, m = fetch_csv(field, agent)
        print(
            f"{label}: rows={rows} "
            f"營收*={m.get('營收*', '(無)')} 機率={m.get('機率', '(無)')} "
            f"人數={m.get('人數', '(無)')} Round={m.get('Round', '(無)')}"
        )
        return rows
    except Exception as exc:
        print(f"{label}: failed: {exc}")
        return 0


server.auth.sign_in(auth)
try:
    print("sign_in OK")
    print("\n--- 對照組 ---")
    report("(無代理篩選)", None, None)
    report("masterAgent=xinstar (小寫, 已知)", "masterAgent", "xinstar")

    print("\n--- MasterAgent (大寫) 候選值測試 ---")
    hits = []
    for agent in CANDIDATES:
        if report(f"MasterAgent={agent}", "MasterAgent", agent) > 0:
            hits.append(agent)

    if hits:
        print(f"\n有資料的 MasterAgent 值: {hits}")
        first = hits[0]
        try:
            view = server.views.get_by_id(OVERALL_VIEW_ID)
            options = TSC.ImageRequestOptions(
                imageresolution=TSC.ImageRequestOptions.Resolution.High, maxage=1
            )
            options.vf("MasterAgent", first)
            server.views.populate_image(view, options)
            size = len(view.image) if view.image else 0
            print(f"[Xin] Overall MasterAgent={first}: image bytes={size}")
            if size:
                filename = f"Xin_Overall_MasterAgent_{first}.png"
                with open(filename, "wb") as f:
                    f.write(view.image)
                print(f"  saved {filename}")
        except Exception as exc:
            print(f"image failed: {exc}")
    else:
        print("\nMasterAgent 大寫也全部 0 列: 這本工作簿對目前權杖確實回傳空資料,")
        print(
            "下一步才是請 Tableau 管理員確認權限/資料來源, 或確認 GK 正式站在 championgame 站點。"
        )
finally:
    try:
        server.auth.sign_out()
    except Exception:
        pass  # session may already be invalid; do not crash like xin_image_check.py did
