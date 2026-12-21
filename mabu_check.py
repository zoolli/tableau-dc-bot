"""Check [MABU] Overall without date filter and with capital MasterAgent."""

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
    sys.exit("缺少環境變數")

now = datetime.now()
today = now.strftime("%m/%d/%Y")
print(f"執行時間 {now:%Y-%m-%d %H:%M} (Asia/Taipei) today={today}")

VIEWS = [
    ("[MABU] Overall", "f44fa10e-8835-4cf7-a355-5b55751a820d"),
    ("[Xin] Overall", "e48b2d9c-7725-4efa-9200-665b6b6778c5"),
]
TESTS = [
    ("無篩選", {}),
    ("時間_=today", {"時間_": today}),
    ("MasterAgent=goodroad", {"MasterAgent": "goodroad"}),
    ("MasterAgent=mabu", {"MasterAgent": "mabu"}),
    ("masterAgent=goodroad", {"masterAgent": "goodroad"}),
    ("createTime=today", {"createTime": today}),
]

auth = TSC.PersonalAccessTokenAuth(token_name, token_value, site_id=site_id)
server = TSC.Server(server_url, use_server_version=True)

with server.auth.sign_in(auth):
    print("sign_in OK")
    for name, view_id in VIEWS:
        print(f"\n=== {name} id={view_id} ===")
        view = server.views.get_by_id(view_id)
        for label, filters in TESTS:
            options = TSC.CSVRequestOptions(maxage=1)
            for k, v in filters.items():
                options.vf(k, v)
            try:
                server.views.populate_csv(view, options)
                text = b"".join(view.csv).decode("utf-8-sig", errors="replace")
                rows = [r for r in csv.reader(io.StringIO(text)) if any(c.strip() for c in r)]
                m = {r[0].strip(): r[1].strip() for r in rows[1:] if len(r) > 1}
                print(
                    f"{label}: rows={len(rows)} 營收*={m.get('營收*', '(無)')} 機率={m.get('機率', '(無)')} 人數={m.get('人數', m.get('☻人數', '(無)'))} Round={m.get('Round', '(無)')}"
                )
                if rows:
                    print("  header:", rows[0][:6])
            except Exception as exc:
                print(f"{label}: failed: {exc}")
        # image for filter pane inspection
        try:
            img_options = TSC.ImageRequestOptions(
                imageresolution=TSC.ImageRequestOptions.Resolution.High
            )
            server.views.populate_image(view, img_options)
            data = view.image
            fname = name.replace("[", "").replace("]", "").replace(" ", "_") + ".png"
            with open(fname, "wb") as f:
                f.write(data)
            print(f"image bytes={len(data)} saved {fname}")
        except Exception as exc:
            print(f"image failed: {exc}")
