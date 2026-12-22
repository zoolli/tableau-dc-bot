"""OpenCode serve (HTTP + SSE) client for the Discord bot.

One responsibility: run one OpenCode prompt in a project directory through
`opencode serve`, forwarding permission / question requests to Discord so the
owner can answer there. bot.py only calls OpenCodeServeClient.run().

Verified against opencode 1.19.6 /doc on 2026-12-22:
  GET  /global/health
  POST /session?directory=...
  POST /session/{id}/prompt_async?directory=...
  GET  /event?directory=...                      (SSE)
  POST /permission/{requestID}/reply?directory=...  {"reply": once|always|reject}
  POST /question/{requestID}/reply?directory=...    {"answers": [[...], ...]}
  POST /question/{requestID}/reject?directory=...
  POST /session/{id}/abort?directory=...
  GET  /session/{id}/message?directory=...
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import pathlib
from typing import Any, Dict, Optional, Tuple

import aiohttp
import discord

logger = logging.getLogger("tableau-dc-bot.opencode_serve")

# How long the owner has to answer a permission / question in Discord.
ANSWER_TIMEOUT_SECONDS = 300


class _PermissionView(discord.ui.View):
    """允許一次 / 永遠允許 / 拒絕 buttons; only the owner can press."""

    def __init__(self, owner_id: str) -> None:
        super().__init__(timeout=ANSWER_TIMEOUT_SECONDS)
        self.owner_id = owner_id
        self.future: asyncio.Future[str] = asyncio.get_running_loop().create_future()

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if str(interaction.user.id) != self.owner_id:
            await interaction.response.send_message("⛔ 只有擁有者可以核准。", ephemeral=True)
            return False
        return True

    def _choose(self, choice: str) -> None:
        if not self.future.done():
            self.future.set_result(choice)
        self.stop()

    @discord.ui.button(label="允許一次", style=discord.ButtonStyle.green)
    async def once(self, interaction: discord.Interaction, button: discord.ui.Button) -> None:
        await interaction.response.send_message("✅ 已允許一次，繼續執行。")
        self._choose("once")

    @discord.ui.button(label="永遠允許", style=discord.ButtonStyle.blurple)
    async def always(self, interaction: discord.Interaction, button: discord.ui.Button) -> None:
        await interaction.response.send_message("✅ 已永遠允許這類操作，繼續執行。")
        self._choose("always")

    @discord.ui.button(label="拒絕", style=discord.ButtonStyle.red)
    async def reject(self, interaction: discord.Interaction, button: discord.ui.Button) -> None:
        await interaction.response.send_message("⛔ 已拒絕。")
        self._choose("reject")

    async def on_timeout(self) -> None:
        self._choose("reject")


class OpenCodeServeClient:
    """Run prompts through a local `opencode serve` instance."""

    def __init__(self, base_url: Optional[str] = None) -> None:
        self.base_url = (
            base_url or os.getenv("OPENCODE_SERVER_URL", "http://127.0.0.1:4096")
        ).rstrip("/")
        # One client instance = one modify task. The plan and fix phases
        # reuse this session so the agent does not re-scan the project.
        self._session_id: Optional[str] = None
        self._progress_msg: Any = None
        self._progress_label = ""
        self._progress_steps: list = []
        self._progress_started = 0.0
        self._progress_last_edit = 0.0

    async def run(
        self,
        ctx: Any,
        bot: Any,
        owner_id: str,
        prompt: str,
        cwd: pathlib.Path,
        timeout: int = 900,
        reuse_session: bool = False,
        progress_msg: Any = None,
        progress_label: str = "",
    ) -> Optional[Tuple[int, str]]:
        """Run one prompt. Returns (exit_code, final_text).

        Returns None when serve is not reachable, so the caller can fall
        back to `opencode run`. Nothing has been started in that case.
        """
        params = {"directory": str(cwd)}
        timeout_cfg = aiohttp.ClientTimeout(total=None, sock_connect=5)
        async with aiohttp.ClientSession(timeout=timeout_cfg) as session:
            if not await self._healthy(session):
                return None
            if reuse_session and self._session_id:
                session_id = self._session_id
            else:
                session_id = await self._create_session(session, params, cwd)
                if session_id is None:
                    return None
                self._session_id = session_id
            self._progress_msg = progress_msg
            self._progress_label = progress_label
            self._progress_steps = []
            self._progress_started = asyncio.get_running_loop().time()
            self._progress_last_edit = 0.0
            return await self._run_session(
                session, ctx, bot, owner_id, prompt, params, session_id, timeout
            )

    # -- HTTP helpers -----------------------------------------------------

    async def _healthy(self, session: aiohttp.ClientSession) -> bool:
        try:
            async with session.get(
                f"{self.base_url}/global/health",
                timeout=aiohttp.ClientTimeout(total=2),
            ) as resp:
                return resp.status == 200
        except Exception:
            return False

    async def _create_session(
        self, session: aiohttp.ClientSession, params: Dict[str, str], cwd: pathlib.Path
    ) -> Optional[str]:
        try:
            async with session.post(
                f"{self.base_url}/session",
                params=params,
                json={"title": f"discord modify {cwd.name}"},
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                if resp.status >= 400:
                    logger.warning("create session failed: %s", resp.status)
                    return None
                data = await resp.json()
                return data.get("id")
        except Exception:
            logger.exception("create session error")
            return None

    async def _post(self, session, path, params, payload=None) -> bool:
        try:
            async with session.post(
                f"{self.base_url}{path}",
                params=params,
                json=payload if payload is not None else {},
                timeout=aiohttp.ClientTimeout(total=15),
            ) as resp:
                return resp.status < 400
        except Exception:
            logger.exception("POST %s failed", path)
            return False

    # -- main session loop -------------------------------------------------

    async def _run_session(
        self, session, ctx, bot, owner_id, prompt, params, session_id, timeout
    ) -> Tuple[int, str]:
        events: asyncio.Queue[Dict[str, Any]] = asyncio.Queue()
        reader = asyncio.create_task(self._read_events(session, params, events))
        text_parts: Dict[str, str] = {}
        try:
            # Subscribe first, then send: permission/question events raised
            # while the prompt runs must not be missed.
            await self._wait_connected(events)
            sent = await self._post(
                session,
                f"/session/{session_id}/prompt_async",
                params,
                {"parts": [{"type": "text", "text": prompt}]},
            )
            if not sent:
                return 1, "prompt_async 送出失敗，serve 可能已停止。"
            deadline = asyncio.get_running_loop().time() + timeout
            while True:
                remaining = deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    await self._post(session, f"/session/{session_id}/abort", params)
                    return 124, "逾時，已中止 OpenCode session。"
                try:
                    event = await asyncio.wait_for(events.get(), timeout=remaining)
                except asyncio.TimeoutError:
                    await self._post(session, f"/session/{session_id}/abort", params)
                    return 124, "逾時，已中止 OpenCode session。"
                result = await self._handle_event(
                    session, ctx, bot, owner_id, params, session_id, event, text_parts
                )
                if result is not None:
                    code, message = result
                    final = await self._final_text(session, params, session_id)
                    return code, final or message or "\n".join(text_parts.values())
        finally:
            reader.cancel()

    async def _wait_connected(self, events: asyncio.Queue) -> None:
        """Wait briefly for server.connected; proceed anyway on timeout."""
        try:
            while True:
                event = await asyncio.wait_for(events.get(), timeout=5)
                if event.get("type") == "server.connected":
                    return
                # Unexpected early event: put it back for the main loop.
                await events.put(event)
                return
        except asyncio.TimeoutError:
            return

    async def _read_events(self, session, params, events: asyncio.Queue) -> None:
        try:
            async with session.get(f"{self.base_url}/event", params=params) as resp:
                async for raw in resp.content:
                    line = raw.decode("utf-8", errors="ignore").strip()
                    if not line.startswith("data:"):
                        continue
                    try:
                        events.put_nowait(json.loads(line[5:].strip()))
                    except json.JSONDecodeError:
                        continue
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("event stream closed")

    async def _handle_event(
        self, session, ctx, bot, owner_id, params, session_id, event, text_parts
    ) -> Optional[Tuple[int, str]]:
        """Handle one SSE event. Returns (code, message) when finished."""
        event_type = event.get("type", "")
        props = event.get("properties") or {}

        if event_type == "message.part.updated":
            part = props.get("part") or {}
            if part.get("sessionID") != session_id:
                return None
            if part.get("type") == "text":
                text_parts[part.get("id", "")] = part.get("text", "")
            elif part.get("type") == "tool":
                await self._report_progress(part)
            return None

        # Everything below must belong to our session.
        if props.get("sessionID") not in (None, session_id):
            return None

        if event_type == "permission.asked":
            await self._answer_permission(session, ctx, owner_id, params, props)
        elif event_type == "question.asked":
            await self._answer_question(session, ctx, bot, owner_id, params, props)
        elif event_type == "session.idle":
            return 0, ""
        elif event_type == "session.error":
            return 1, f"OpenCode session 錯誤：{json.dumps(props.get('error'), ensure_ascii=False)[:500]}"
        return None

    async def _report_progress(self, part: Dict[str, Any]) -> None:
        """Edit the progress message with the latest tool steps (throttled)."""
        if self._progress_msg is None:
            return
        state = part.get("state") or {}
        tool = part.get("tool", "")
        detail = state.get("title") or ""
        if not detail:
            inp = state.get("input") or {}
            detail = str(
                inp.get("command") or inp.get("filePath") or inp.get("pattern") or ""
            )
        step = f"{tool} {detail}".strip()[:110]
        if not step or (self._progress_steps and self._progress_steps[-1] == step):
            return
        self._progress_steps.append(step)
        now = asyncio.get_running_loop().time()
        if now - self._progress_last_edit < 3:
            return
        self._progress_last_edit = now
        elapsed = int(now - self._progress_started)
        lines = [f"{self._progress_label}（已用 {elapsed} 秒）", "最近步驟："]
        lines += [f"・{item}" for item in self._progress_steps[-3:]]
        try:
            await self._progress_msg.edit(content="\n".join(lines)[:1900])
        except Exception:
            logger.debug("progress edit failed", exc_info=True)

    # -- Discord forwarding -------------------------------------------------

    async def _answer_permission(self, session, ctx, owner_id, params, props) -> None:
        request_id = props.get("id", "")
        permission = props.get("permission", "")
        patterns = ", ".join(props.get("patterns") or [])
        view = _PermissionView(owner_id)
        await ctx.send(
            f"❓ **OpenCode 需要權限**：`{permission}`"
            + (f"\n對象：`{patterns[:300]}`" if patterns else "")
            + f"\n請在 {ANSWER_TIMEOUT_SECONDS // 60} 分鐘內按按鈕，逾時自動拒絕。",
            view=view,
        )
        try:
            choice = await asyncio.wait_for(
                view.future, timeout=ANSWER_TIMEOUT_SECONDS + 5
            )
        except asyncio.TimeoutError:
            choice = "reject"
            await ctx.send("⏰ 權限請求逾時，已自動拒絕。")
        await self._post(
            session, f"/permission/{request_id}/reply", params, {"reply": choice}
        )

    async def _answer_question(self, session, ctx, bot, owner_id, params, props) -> None:
        request_id = props.get("id", "")
        answers = []
        for question in props.get("questions") or []:
            options = question.get("options") or []
            lines = [f"❓ **OpenCode 提問**：{question.get('question', '')}"]
            for index, option in enumerate(options, start=1):
                label = option.get("label", "")
                desc = option.get("description", "")
                lines.append(f"{index}. {label}" + (f"（{desc}）" if desc else ""))
            lines.append(
                f"請直接回覆答案（可回選項編號），{ANSWER_TIMEOUT_SECONDS // 60} 分鐘內有效。"
            )
            await ctx.send("\n".join(lines)[:1900])

            def check(message) -> bool:
                return (
                    str(message.author.id) == owner_id
                    and message.channel.id == ctx.channel.id
                    and bool(message.content.strip())
                )

            try:
                reply = await bot.wait_for(
                    "message", check=check, timeout=ANSWER_TIMEOUT_SECONDS
                )
            except asyncio.TimeoutError:
                await ctx.send("⏰ 提問逾時，已取消這個問題。")
                await self._post(session, f"/question/{request_id}/reject", params)
                return
            answer = reply.content.strip()
            if answer.isdigit() and 1 <= int(answer) <= len(options):
                answer = options[int(answer) - 1].get("label", answer)
            answers.append([answer])
        await self._post(
            session, f"/question/{request_id}/reply", params, {"answers": answers}
        )

    async def _final_text(self, session, params, session_id) -> str:
        """Last assistant text from the session, or '' if unavailable."""
        try:
            async with session.get(
                f"{self.base_url}/session/{session_id}/message",
                params=params,
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                if resp.status >= 400:
                    return ""
                messages = await resp.json()
        except Exception:
            return ""
        for message in reversed(messages or []):
            info = message.get("info") or {}
            if info.get("role") != "assistant":
                continue
            texts = [
                part.get("text", "")
                for part in message.get("parts") or []
                if part.get("type") == "text" and part.get("text")
            ]
            if texts:
                return "\n".join(texts)
        return ""
