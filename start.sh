#!/bin/zsh
cd "$(dirname "$0")" || exit 1
if pgrep -f "venv/bin/python bot.py" >/dev/null; then
  echo "bot 已經在跑，不重複啟動。先 Ctrl+C 關掉舊的再啟動。"
  exit 1
fi
exec caffeinate -dimsu venv/bin/python bot.py
