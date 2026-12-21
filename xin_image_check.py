"""Check if [Xin] formal views return image even though CSV is empty."""

import os
import sys

import tableauserverclient as TSC
from dotenv import load_dotenv

load_dotenv()
server_url = os.getenv("TABLEAU_SERVER_URL")
site_id = os.getenv("TABLEAU_SITE_ID", "")
token_name = os.getenv("TABLEAU_TOKEN_NAME")
token_value = os.getenv("TABLEAU_TOKEN_VALUE")
if not server_url or not token_name or not token_value:
    sys.exit("缺少 TABLEAU_SERVER_URL / TABLEAU_TOKEN_NAME / TABLEAU_TOKEN_VALUE")

VIEWS = [
    ("[Xin] Overall", "e48b2d9c-7725-4efa-9200-665b6b6778c5"),
    ("[xinstar] Overall", "701ba066-b7ce-486e-9695-2e1c203cb650"),
    ("[GK測試站] Overall", "9eed77eb-83aa-4ec8-b45e-84ceeb4d1155"),
]
auth = TSC.PersonalAccessTokenAuth(token_name, token_value, site_id=site_id)
server = TSC.Server(server_url, use_server_version=True)
with server.auth.sign_in(auth):
    print("sign_in OK")
    for name, view_id in VIEWS:
        try:
            view = server.views.get_by_id(view_id)
            options = TSC.ImageRequestOptions(
                imageresolution=TSC.ImageRequestOptions.Resolution.High, maxage=1
            )
            server.views.populate_image(view, options)
            size = len(view.image) if view.image else 0
            print(f"{name}: image bytes={size}")
            if size:
                filename = name.replace("[", "").replace("]", "").replace(" ", "_") + ".png"
                with open(filename, "wb") as f:
                    f.write(view.image)
                print(f"  saved {filename}")
        except Exception as exc:
            print(f"{name}: failed: {exc}")
