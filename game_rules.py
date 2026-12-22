"""Game rules / project questions for the Discord bot.

One responsibility: answer questions about a game project from its own
documents, in the owner's fixed reading order:
  1. {code}-math/doc/game_rules.md
  2. {code}-math/doc/*.md
  3. {code}-slot-game-server/doc/*.md
  4. {code}-math/src/prob
BOT_RULES.md is the *modification* rules; it is only read when the question
is about modification rules, never for game rules questions.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import pathlib
import re
from typing import Callable, List, Optional

import aiohttp

logger = logging.getLogger("tableau-dc-bot.game_rules")

TRIGGER_KEYWORDS = ("遊戲規則", "專案規則", "遊戲程式", "遊戲專案", "盤面", "消除規則", "修改規則")
MODIFICATION_KEYWORDS = ("修改規則", "bot規則", "BOT規則", "BOT_RULES", "改code規則", "改 code 規則")
CODE_KEYWORDS = (
    "盤面", "消除", "cascade", "board", "FG", "BG", "freeGame", "bonusGame",
    "rows", "cols", "width", "height", "reel", "symbol", "prob", "ng", "fg", "bg",
)


def _read(path: pathlib.Path, limit: int) -> str:
    return path.read_text(encoding="utf-8", errors="ignore")[:limit]


async def _git_update(channel, game_dir: pathlib.Path) -> bool:
    """git pull --ff-only each sub-project; conflict -> notify and stop."""
    for sub in sorted(d for d in game_dir.iterdir() if d.is_dir()):
        try:
            proc = await asyncio.create_subprocess_exec(
                "git", "pull", "--ff-only", cwd=str(sub),
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
            )
            out, _ = await asyncio.wait_for(proc.communicate(), timeout=120)
        except Exception as exc:
            await channel.send(content=f"⚠️ {sub.name} git update 失敗：{str(exc)[:120]}")
            return False
        if proc.returncode != 0:
            await channel.send(
                content=f"⚠️ {sub.name} git update 失敗或有衝突，已停止查詢：\n"
                f"{out.decode(errors='ignore')[-1000:]}"
            )
            return False
    return True


def _collect_game_texts(workspace: pathlib.Path, code: str) -> List[str]:
    """Game documents in reading order; game_rules.md first."""
    game_dir = workspace / code
    math_dir = game_dir / f"{code}-math"
    server_dir = game_dir / f"{code}-slot-game-server"
    texts: List[str] = []
    seen = set()

    def add(path: pathlib.Path, limit: int) -> None:
        if path.is_file() and path not in seen:
            seen.add(path)
            texts.append(f"[{path.relative_to(workspace)}]\n" + _read(path, limit))

    add(math_dir / "doc" / "game_rules.md", 6000)
    for doc_dir in (math_dir / "doc", server_dir / "doc"):
        if doc_dir.is_dir():
            for path in sorted(doc_dir.rglob("*.md")):
                add(path, 2500)
    prob_dir = math_dir / "src" / "prob"
    if prob_dir.is_dir():
        for path in sorted(prob_dir.rglob("*")):
            if path.suffix.lower() in (".ts", ".js", ".json"):
                add(path, 2000)
    if not texts:
        # No documents at all: fall back to code keyword snippets.
        snippets = []
        for path in sorted(game_dir.rglob("*")):
            if not path.is_file() or "node_modules" in path.parts or ".git" in path.parts:
                continue
            if path.suffix.lower() not in (".ts", ".js", ".json", ".md"):
                continue
            for i, line in enumerate(_read(path, 200000).splitlines(), start=1):
                if any(k in line for k in CODE_KEYWORDS):
                    snippets.append(
                        f"{path.relative_to(workspace)}:{i}: {line.strip()[:160]}"
                    )
                    if len(snippets) >= 80:
                        break
            if len(snippets) >= 80:
                break
        if snippets:
            texts.append("[code 關鍵字搜尋]\n" + "\n".join(snippets))
    return texts


async def _ask_ai(prompt: str, ssl_connector: Optional[Callable]) -> tuple[str, List[str]]:
    """Gemini -> OpenCode -> LocModel. Returns (reply, errors)."""
    errors: List[str] = []

    async def post_json(url, payload, headers=None, timeout=30):
        connector = ssl_connector() if ssl_connector else None
        async with aiohttp.ClientSession(connector=connector) as session:
            async with session.post(
                url, json=payload, headers=headers,
                timeout=aiohttp.ClientTimeout(total=timeout),
            ) as resp:
                body = await resp.text()
                if resp.status >= 400:
                    raise RuntimeError(f"{resp.status} {body[:200]}")
                return json.loads(body)

    for provider in ("gemini", "opencode", "locmodel"):
        try:
            if provider == "gemini":
                key = os.getenv("GEMINI_API_KEY")
                if not key:
                    raise ValueError("GEMINI_API_KEY 未設定")
                data = await post_json(
                    "https://generativelanguage.googleapis.com/v1beta/models/"
                    f"gemini-3.5-flash-lite:generateContent?key={key}",
                    {
                        "contents": [{"parts": [{"text": prompt}]}],
                        "generationConfig": {"responseMimeType": "application/json"},
                    },
                )
                text = data["candidates"][0]["content"]["parts"][0]["text"]
            elif provider == "opencode":
                key = os.getenv("OPENCODE_API_KEY")
                headers = {"Content-Type": "application/json"}
                if key:
                    headers["x-api-key"] = key
                    headers["Authorization"] = f"Bearer {key}"
                data = await post_json(
                    "https://opencode.ai/zen/v1/chat/completions",
                    {
                        "model": os.getenv("OPENCODE_MODEL", "deepseek-v4-flash-free"),
                        "messages": [{"role": "user", "content": prompt}],
                        "response_format": {"type": "json_object"},
                    },
                    headers=headers,
                )
                text = data["choices"][0]["message"]["content"]
            else:
                data = await post_json(
                    os.getenv("LOCMODEL_URL", "http://localhost:8686/v1/chat/completions"),
                    {
                        "model": os.getenv(
                            "LOCMODEL_MODEL",
                            "/Users/user/AI-Models/unsloth__Qwen3.6-35B-A3B-GGUF/"
                            "Qwen3.6-35B-A3B-UD-Q3_K_XL.gguf",
                        ),
                        "messages": [{"role": "user", "content": prompt}],
                        "response_format": {"type": "json_object"},
                    },
                    timeout=180,
                )
                text = data["choices"][0]["message"]["content"]
            reply = json.loads(text[text.index("{"):text.rindex("}") + 1]).get("reply", "")
            if reply:
                return reply, errors
            errors.append(f"{provider}：空回覆")
        except Exception as exc:
            errors.append(f"{provider}：{str(exc)[:160]}")
    return "", errors


async def send_game_rules_to_channel(
    channel, user_text: str, ssl_connector: Optional[Callable] = None
) -> bool:
    """Answer a game/modification rules question. False = not our question."""
    if not any(k in user_text for k in TRIGGER_KEYWORDS):
        return False
    workspace = pathlib.Path.home() / "Documents" / "workspace"

    if any(k in user_text for k in MODIFICATION_KEYWORDS):
        rules = workspace / "BOT_RULES.md"
        texts = ["[BOT_RULES.md]\n" + _read(rules, 6000)] if rules.exists() else []
    else:
        match = re.search(r"(\d{3,4})", user_text)
        code = match.group(1) if match else None
        game_dir = workspace / code if code else None
        if not game_dir or not game_dir.is_dir():
            await channel.send(content="⚠️ 找不到該遊戲專案，未確認。請帶遊戲代號，例如 0071。")
            return True
        if not await _git_update(channel, game_dir):
            return True
        texts = _collect_game_texts(workspace, code)

    if not texts:
        await channel.send(content="⚠️ 找不到規則文件，未確認。")
        return True

    prompt = (
        "你是軟體工程師，依以下文件簡單回答使用者問題，繁體中文，結論先行，"
        "不要猜文件沒有的內容，沒有就說未確認。只輸出 JSON："
        '{"reply":"回答"}\n'
        f"使用者問題：{user_text}\n\n" + "\n\n".join(texts)[:16000]
    )
    reply, errors = await _ask_ai(prompt, ssl_connector)
    if reply:
        await channel.send(content=reply[:1900])
    else:
        # Fallback excerpt starts with the highest-priority document
        # (game_rules.md), never with BOT_RULES for a game question.
        await channel.send(
            content="⚠️ AI 失敗回報：" + "；".join(errors)
            + "\n文件節錄：\n" + texts[0][:1500]
        )
    return True
