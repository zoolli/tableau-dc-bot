import json
import time
import urllib.error
import urllib.request
from datetime import datetime

MODEL = "/Users/user/AI-Models/unsloth__Qwen3.6-35B-A3B-GGUF/Qwen3.6-35B-A3B-UD-Q3_K_XL.gguf"
today = datetime.now().strftime("%Y-%m-%d")
prompt = (
    f"你是 Tableau 原始資料查詢規劃器，今天 {today} (Asia/Taipei)。只輸出 JSON。\n"
    "已知總代理 masterAgent：xinstar、ace8866、jzcom88、gglory7733、dzwgame。\n"
    "可用分組欄位 group_by 只能選：masterAgent, agentID, source, gameID, gameName_tw, dayTime, platformName, currencyType。\n"
    "規則：問每個代理比較 group_by=[masterAgent]。日期換算成 YYYY-MM-DD 陣列 dates，未指定用今天。\n"
    "sort 只能選 revenue, totalBet, rtp, rounds, people。limit 預設 30。\n"
    'JSON：{"can_do":true,"reply":"繁體中文簡短回覆","group_by":["masterAgent"],'
    '"filters":{"masterAgent":null,"source":null,"gameID":null},"dates":["YYYY-MM-DD"],"sort":"revenue","limit":30}\n'
    "使用者訊息：查今天每個總代理比較"
)
payload = {
    "model": MODEL,
    "messages": [{"role": "user", "content": prompt}],
    "response_format": {"type": "json_object"},
}
req = urllib.request.Request(
    "http://localhost:8686/v1/chat/completions",
    data=json.dumps(payload).encode(),
    headers={"Content-Type": "application/json"},
)
t0 = time.time()
try:
    with urllib.request.urlopen(req, timeout=180) as resp:
        data = json.loads(resp.read())
except urllib.error.HTTPError as e:
    print(f"FAIL HTTP {e.code}（{time.time() - t0:.1f} 秒）:", e.read().decode()[:300])
    raise SystemExit
except Exception as e:
    print(f"FAIL 連不上 LocModel（{time.time() - t0:.1f} 秒）:", e)
    print("先確認 LocModel 裡模型有在跑，再重跑一次。")
    raise SystemExit
elapsed = time.time() - t0
text = data["choices"][0]["message"]["content"]
try:
    spec = json.loads(text[text.index("{") : text.rindex("}") + 1])
except Exception:
    print(f"FAIL 回覆不是 JSON（{elapsed:.1f} 秒）:", text[:300])
    raise SystemExit
ok = spec.get("group_by") == ["masterAgent"] and spec.get("dates") == [today]
print(f"{'PASS' if ok else '規格不符'}，耗時 {elapsed:.1f} 秒")
print(json.dumps(spec, ensure_ascii=False))
if elapsed > 60:
    print("超過 60 秒：建議 LocModel 換 Qwen3.5-9B 再測，35B 對 bot 備援太慢。")
elif elapsed > 30:
    print("30～60 秒：能用，但額度用完時 Discord 查詢要等半分鐘以上。")
else:
    print("30 秒內：速度可以當第三層備援。")
