"""
astrbot_plugin_subagent_session — 子代理会话上下文持久化 v1.2.0

让子代理在同一会话内持续复用工作上下文，直到：
- 会话超时（可配置 timeout）
- 上下文过长触发修剪（可配置 token 阈值）
- 主会话结束

v1.2.0 更新：
- 任务状态机：追踪每个子代理执行任务，会话中断后自动检测未完成任务
- 下一会话调用子代理时自动注入未完成任务警告
- 主Agent工具没收模式：可选没收主Agent所有原生工具，仅保留transfer_to_*，强制通过子代理执行

v1.1.0 更新：
- 支持磁盘持久化（重启不丢失）
- per-UMO 异步并发锁保护
- 原子写入防止数据损坏
- 修复 metadata.yaml 版本号不一致
"""

import asyncio
import copy
import hashlib
import json
import os
import shutil
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from astrbot.api import logger, star
from astrbot.api.event import filter
from astrbot.api.star import Context, Star, register, StarTools
from astrbot.core.agent.hooks import BaseAgentRunHooks
from astrbot.core.agent.run_context import ContextWrapper
from astrbot.core.agent.message import Message
from astrbot.core.agent.tool import ToolSet
from astrbot.core.provider.entities import LLMResponse
from astrbot.core.astr_agent_context import AstrAgentContext

UTC = timezone.utc


# ═══════════════════════════════════════════════════════════════════
# Task State Manager — 子代理任务状态机（v1.2.0）
# ═══════════════════════════════════════════════════════════════════

class TaskStateManager:
    """管理子代理任务生命周期，支持会话中断后检测未完成任务。

    每个 (session_id, subagent_name) 的当前任务状态持久化到磁盘。
    状态流转: pending → running → completed / failed

    存储目录: data/subagent_sessions/tasks/{umo_hash}.json
    """

    def __init__(self, data_dir: Path, enabled: bool = True):
        self.enabled = enabled
        if not enabled:
            self._tasks: dict[str, dict] = {}
            return

        self.tasks_dir = data_dir / "tasks"
        self.tasks_dir.mkdir(parents=True, exist_ok=True)
        self._locks: dict[str, asyncio.Lock] = {}
        self._locks_guard = asyncio.Lock()
        logger.info(f"[SubAgentSession] 任务状态机已启用 → {self.tasks_dir}")

    @staticmethod
    def _umo_hash(session_id: str) -> str:
        return hashlib.sha256(session_id.encode()).hexdigest()[:16]

    def _task_path(self, session_id: str) -> Path:
        return self.tasks_dir / f"{self._umo_hash(session_id)}.json"

    async def _acquire_lock(self, session_id: str):
        if not self.enabled:
            class _NoopCtx:
                async def __aenter__(self): return None
                async def __aexit__(self, *a): pass
            return _NoopCtx()
        async with self._locks_guard:
            if session_id not in self._locks:
                self._locks[session_id] = asyncio.Lock()
            return self._locks[session_id]

    @staticmethod
    def _read_json(path: Path) -> dict[str, Any]:
        if not path.exists():
            return {"tasks": {}}
        with path.open("r", encoding="utf-8") as fh:
            return json.load(fh)

    @staticmethod
    def _write_json_atomic(path: Path, payload: dict[str, Any]) -> None:
        temp_path = path.with_suffix(f"{path.suffix}.tmp")
        with temp_path.open("w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, indent=2)
        os.replace(temp_path, path)

    # ── 公共接口 ──

    async def create_task(
        self, session_id: str, subagent_name: str, input_text: str
    ) -> str:
        """创建任务并标记为 running。返回 task_id。"""
        task_id = uuid.uuid4().hex[:12]
        if not self.enabled:
            self._tasks[task_id] = {
                "subagent_name": subagent_name,
                "session_id": session_id,
                "status": "running",
                "input": input_text[:500],
            }
            return task_id

        lock = await self._acquire_lock(session_id)
        async with lock:
            path = self._task_path(session_id)
            data = await asyncio.to_thread(self._read_json, path)
            data["tasks"][task_id] = {
                "subagent_name": subagent_name,
                "session_id": session_id,
                "status": "running",
                "input": input_text[:500],
                "created_at": datetime.now(UTC).isoformat(),
                "updated_at": datetime.now(UTC).isoformat(),
            }
            await asyncio.to_thread(self._write_json_atomic, path, data)
        logger.debug(
            f"[SubAgentSession] Task {task_id} created (running): "
            f"{subagent_name}@{session_id[:16]}..."
        )
        return task_id

    async def update_task(
        self, task_id: str, session_id: str, status: str, error: str = ""
    ) -> None:
        """更新任务状态。status: completed / failed。"""
        if not self.enabled:
            if task_id in self._tasks:
                self._tasks[task_id]["status"] = status
            return

        lock = await self._acquire_lock(session_id)
        async with lock:
            path = self._task_path(session_id)
            data = await asyncio.to_thread(self._read_json, path)
            if task_id in data["tasks"]:
                data["tasks"][task_id]["status"] = status
                data["tasks"][task_id]["updated_at"] = datetime.now(UTC).isoformat()
                if error:
                    data["tasks"][task_id]["error"] = error
                await asyncio.to_thread(self._write_json_atomic, path, data)
                logger.debug(
                    f"[SubAgentSession] Task {task_id} → {status}"
                )

    def scan_pending_for_session(self, session_id: str) -> list[dict]:
        """扫描指定会话的未完成任务（status == 'running'）。"""
        if not self.enabled:
            return [
                t for t in self._tasks.values()
                if t.get("session_id") == session_id and t["status"] == "running"
            ]

        path = self._task_path(session_id)
        if not path.exists():
            return []
        try:
            data = self._read_json(path)
        except Exception:
            return []
        return [
            {"task_id": tid, **tinfo}
            for tid, tinfo in data.get("tasks", {}).items()
            if tinfo.get("status") == "running"
        ]

    def scan_all_pending(self) -> dict[str, list[dict]]:
        """扫描所有未完成任务，按 session_id 分组返回。"""
        if not self.enabled:
            result: dict[str, list[dict]] = {}
            for tid, t in self._tasks.items():
                if t["status"] == "running":
                    sid = t.get("session_id", "")
                    result.setdefault(sid, []).append({"task_id": tid, **t})
            return result

        result: dict[str, list[dict]] = {}
        if not self.tasks_dir.exists():
            return result
        for fpath in self.tasks_dir.glob("*.json"):
            try:
                data = self._read_json(fpath)
            except Exception:
                continue
            for tid, tinfo in data.get("tasks", {}).items():
                if tinfo.get("status") == "running":
                    sid = tinfo.get("session_id", "")
                    result.setdefault(sid, []).append({"task_id": tid, **tinfo})
        return result

    def clear_session_tasks(self, session_id: str) -> None:
        """清除某会话的所有已完成/失败任务记录。"""
        if not self.enabled:
            self._tasks = {
                k: v for k, v in self._tasks.items()
                if v.get("session_id") != session_id
            }
            return

        path = self._task_path(session_id)
        if not path.exists():
            return
        try:
            data = self._read_json(path)
        except Exception:
            return
        # 只保留 running 状态的任务
        data["tasks"] = {
            tid: t for tid, t in data.get("tasks", {}).items()
            if t.get("status") == "running"
        }
        if data["tasks"]:
            try:
                self._write_json_atomic(path, data)
            except Exception:
                pass
        else:
            try:
                path.unlink(missing_ok=True)
            except OSError:
                pass


# ═══════════════════════════════════════════════════════════════════
# Context Store（磁盘持久化版）
# ═══════════════════════════════════════════════════════════════════

class SubagentContextStore:
    """存储和管理子代理会话上下文。

    v1.1.0: 磁盘持久化（JSON 文件 + 原子写入），支持重启后恢复。
    目录结构: data/subagent_sessions/sessions/{umo_hash}/{agent_hash}.json
    每个 (session_id, subagent_name) 一个独立 JSON 文件。
    """

    def __init__(
        self,
        max_turns: int = 10,
        timeout_minutes: int = 60,
        prune_threshold_tokens: int = 8000,
        persist_to_disk: bool = True,
    ):
        self.max_turns = max_turns
        self.timeout_minutes = timeout_minutes
        self.prune_threshold_tokens = prune_threshold_tokens
        self.persist_to_disk = persist_to_disk

        if persist_to_disk:
            self.data_dir = StarTools.get_data_dir("subagent_sessions")
            self.sessions_dir = self.data_dir / "sessions"
            self.sessions_dir.mkdir(parents=True, exist_ok=True)
            self._umo_locks: dict[str, asyncio.Lock] = {}
            self._locks_guard = asyncio.Lock()
            logger.info(
                f"[SubAgentSession] 磁盘持久化已启用 → {self.sessions_dir}"
            )
        else:
            self._store: dict[str, dict] = {}
            logger.info("[SubAgentSession] 使用内存存储（重启后丢失）")

    # ── 路径工具 ──

    @staticmethod
    def _make_key(session_id: str, subagent_name: str) -> str:
        return f"{session_id}:::{subagent_name}"

    def _session_dir(self, session_id: str) -> Path:
        """每个 session_id (UMO) 一个子目录。"""
        hash_key = hashlib.sha256(session_id.encode()).hexdigest()[:16]
        return self.sessions_dir / hash_key

    def _session_path(self, session_id: str, subagent_name: str) -> Path:
        """每个子代理一个 JSON 文件。"""
        hash_key = hashlib.sha256(subagent_name.encode()).hexdigest()[:16]
        sdir = self._session_dir(session_id)
        sdir.mkdir(parents=True, exist_ok=True)
        return sdir / f"{hash_key}.json"

    # ── 并发控制 ──

    async def _acquire_umo_lock(self, session_id: str):
        """获取 per-UMO 异步锁，确保同一会话的并发操作串行化。"""
        if not self.persist_to_disk:
            class _NoopCtx:
                async def __aenter__(self): return None
                async def __aexit__(self, *a): pass
            return _NoopCtx()

        async with self._locks_guard:
            if session_id not in self._umo_locks:
                self._umo_locks[session_id] = asyncio.Lock()
            return self._umo_locks[session_id]

    # ── 文件 I/O ──

    @staticmethod
    def _read_json(path: Path) -> dict[str, Any] | None:
        with path.open("r", encoding="utf-8") as fh:
            data = json.load(fh)
        return data if isinstance(data, dict) else None

    @staticmethod
    def _write_json_atomic(path: Path, payload: dict[str, Any]) -> None:
        temp_path = path.with_suffix(f"{path.suffix}.tmp")
        with temp_path.open("w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, indent=2)
        os.replace(temp_path, path)

    # ── 公共接口 ──

    async def get(
        self, session_id: str, subagent_name: str
    ) -> list[Message] | None:
        """获取持久化上下文。过期/不存在返回 None。"""
        if not self.persist_to_disk:
            key = self._make_key(session_id, subagent_name)
            entry = self._store.get(key)
            if entry is None:
                return None
            if time.time() - entry["last_access"] > self.timeout_minutes * 60:
                del self._store[key]
                logger.debug(f"[SubAgentSession] Context expired for key={key}")
                return None
            entry["last_access"] = time.time()
            msgs = entry["messages"]
            logger.debug(
                f"[SubAgentSession] Loaded {len(msgs)} messages for {subagent_name}"
            )
            return list(msgs)

        lock = await self._acquire_umo_lock(session_id)
        async with lock:
            path = self._session_path(session_id, subagent_name)
            if not path.exists():
                return None

            try:
                data = await asyncio.to_thread(self._read_json, path)
            except Exception as exc:
                logger.error(
                    f"[SubAgentSession] 读取 session 文件失败 ({subagent_name}): {exc}"
                )
                return None

            if data is None:
                return None

            # 检查过期
            if self.timeout_minutes > 0:
                updated_at_str = data.get("updated_at", "")
                if updated_at_str:
                    try:
                        updated_at = datetime.fromisoformat(updated_at_str)
                        if updated_at.tzinfo is None:
                            updated_at = updated_at.replace(tzinfo=UTC)
                        if datetime.now(UTC) - updated_at > timedelta(
                            minutes=self.timeout_minutes
                        ):
                            path.unlink(missing_ok=True)
                            logger.debug(
                                f"[SubAgentSession] Session expired: "
                                f"{subagent_name}@{session_id[:16]}..."
                            )
                            return None
                    except (ValueError, OSError):
                        pass

            raw_messages = data.get("messages", [])
            messages = [
                Message.model_validate(m)
                for m in raw_messages
                if isinstance(m, dict)
            ]
            logger.debug(
                f"[SubAgentSession] Loaded {len(messages)} messages "
                f"from disk for {subagent_name}"
            )
            return messages

    async def save(
        self,
        session_id: str,
        subagent_name: str,
        messages: list[Message],
    ) -> None:
        """持久化上下文，自动修剪。"""
        pruned = self._prune(messages)

        if not self.persist_to_disk:
            key = self._make_key(session_id, subagent_name)
            self._store[key] = {
                "messages": pruned,
                "last_access": time.time(),
            }
            logger.debug(
                f"[SubAgentSession] Saved {len(pruned)} messages "
                f"for {subagent_name} (was {len(messages)})"
            )
            return

        lock = await self._acquire_umo_lock(session_id)
        async with lock:
            path = self._session_path(session_id, subagent_name)
            payload = {
                "session_id": session_id,
                "subagent_name": subagent_name,
                "messages": [m.model_dump() for m in pruned],
                "updated_at": datetime.now(UTC).isoformat(),
            }
            try:
                await asyncio.to_thread(self._write_json_atomic, path, payload)
                logger.debug(
                    f"[SubAgentSession] Saved {len(pruned)} messages to disk "
                    f"for {subagent_name} (was {len(messages)})"
                )
            except Exception as exc:
                logger.error(
                    f"[SubAgentSession] 写入 session 文件失败 ({subagent_name}): {exc}"
                )

    async def clear(
        self, session_id: str, subagent_name: str | None = None
    ) -> None:
        """清除上下文。subagent_name=None 时清除该 session 的全部子代理。"""
        if not self.persist_to_disk:
            if subagent_name:
                key = self._make_key(session_id, subagent_name)
                self._store.pop(key, None)
            else:
                prefix = f"{session_id}:::"
                keys_to_del = [k for k in self._store if k.startswith(prefix)]
                for k in keys_to_del:
                    del self._store[k]
            return

        lock = await self._acquire_umo_lock(session_id)
        async with lock:
            if subagent_name:
                path = self._session_path(session_id, subagent_name)
                try:
                    path.unlink(missing_ok=True)
                except OSError:
                    pass
            else:
                sdir = self._session_dir(session_id)
                try:
                    shutil.rmtree(sdir, ignore_errors=True)
                except OSError:
                    pass
            logger.debug(
                f"[SubAgentSession] Cleared context: "
                f"umo={session_id[:16]}... agent={subagent_name or 'ALL'}"
            )

    # ── 修剪 ──

    def _prune(self, messages: list[Message]) -> list[Message]:
        if not messages:
            return messages
        if self.max_turns > 0:
            msgs = self._prune_by_turns(messages)
        else:
            msgs = list(messages)
        if self.prune_threshold_tokens > 0:
            msgs = self._prune_by_tokens(msgs)
        return msgs

    def _prune_by_turns(self, messages: list[Message]) -> list[Message]:
        if len(messages) <= self.max_turns * 2:
            return list(messages)

        turn_count = 0
        keep_from = len(messages)
        seen_assistant = False
        for i in range(len(messages) - 1, -1, -1):
            role = messages[i].role
            if role in ("assistant", "tool"):
                if role == "assistant" and not seen_assistant:
                    turn_count += 1
                    seen_assistant = True
                elif role == "tool":
                    seen_assistant = False
            elif role == "user":
                turn_count += 1
                seen_assistant = False
            if turn_count >= self.max_turns:
                keep_from = i
                break
        return list(messages[keep_from:])

    def _prune_by_tokens(self, messages: list[Message]) -> list[Message]:
        estimated = self._estimate_tokens(messages)
        if estimated <= self.prune_threshold_tokens:
            return messages

        while len(messages) > 1:
            estimated = self._estimate_tokens(messages)
            if estimated <= self.prune_threshold_tokens:
                break
            messages = messages[1:]
        return messages

    @staticmethod
    def _estimate_tokens(messages: list[Message]) -> int:
        total = 0
        for msg in messages:
            content_str = str(msg.content) if msg.content else ""
            total += len(content_str) // 3
        return total

    def cleanup_locks(self) -> None:
        if self.persist_to_disk:
            self._umo_locks.clear()


# ═══════════════════════════════════════════════════════════════════
# Agent Hooks — 捕获子代理对话上下文
# ═══════════════════════════════════════════════════════════════════

class SessionCaptureHooks(BaseAgentRunHooks[AstrAgentContext]):
    """在子代理执行完毕后捕获其完整对话历史。"""

    def __init__(
        self,
        store: SubagentContextStore,
        session_id: str,
        subagent_name: str,
        debug: bool = False,
    ):
        super().__init__()
        self._store = store
        self._session_id = session_id
        self._subagent_name = subagent_name
        self._debug = debug
        self.captured_messages: list[Message] | None = None

    async def on_agent_done(
        self,
        run_context: ContextWrapper[AstrAgentContext],
        llm_response: LLMResponse,
    ) -> None:
        messages = run_context.messages
        self.captured_messages = copy.deepcopy(messages)
        if self._debug:
            logger.debug(
                f"[SubAgentSession] Captured {len(self.captured_messages)} "
                f"messages for {self._subagent_name}"
            )

    async def on_agent_begin(
        self, run_context: ContextWrapper[AstrAgentContext]
    ) -> None:
        if self._debug:
            logger.debug(
                f"[SubAgentSession] Agent begin for {self._subagent_name}"
            )


# ═══════════════════════════════════════════════════════════════════
# Plugin Entry
# ═══════════════════════════════════════════════════════════════════

@register(
    "astrbot_plugin_subagent_session",
    "SubAgent Session Keeper",
    "让子代理在同一会话内持续复用工作上下文。v1.2.0 新增任务状态机，防止会话中断丢任务。",
    "v1.2.0",
)
class SubAgentSessionPlugin(Star):
    """子代理会话持久化插件。

    Monkey-patch FunctionToolExecutor._execute_handoff 以在子代理调用前后
    注入和捕获上下文，实现同会话内子代理上下文的持续复用。

    v1.2.0: 任务状态机——追踪每个子代理执行，会话中断后自动检测未完成任务。
            主Agent工具没收模式——可选没收主Agent所有工具，仅保留transfer_to_*。
    v1.1.0: 支持磁盘持久化，重启后自动恢复上下文。
    """

    def __init__(self, context: Context, config: dict = None):
        super().__init__(context)
        self.config = config or {}
        self._original_execute_handoff = None
        self._store: SubagentContextStore | None = None
        self._task_mgr: TaskStateManager | None = None
        self._debug = False
        self._task_tracking = True
        self._strip_tools = False

    async def initialize(self) -> None:
        """加载配置并应用 monkey-patch。"""
        cfg = self.config.get("subagent_session", {})
        enabled = cfg.get("enabled", True)

        if not enabled:
            logger.info("[SubAgentSession] Plugin disabled by config.")
            return

        self._debug = cfg.get("debug_log", False)
        self._task_tracking = cfg.get("task_tracking", True)

        # 兼容旧配置
        timeout_minutes = cfg.get("session_timeout_minutes")
        if timeout_minutes is None:
            old_ttl = cfg.get("session_ttl_seconds", 3600)
            timeout_minutes = max(1, old_ttl // 60)

        self._store = SubagentContextStore(
            max_turns=cfg.get("max_stored_turns", 10),
            timeout_minutes=timeout_minutes,
            prune_threshold_tokens=cfg.get("prune_threshold_tokens", 8000),
            persist_to_disk=cfg.get("persist_to_disk", True),
        )

        # 初始化任务状态管理器
        if self._store.persist_to_disk:
            self._task_mgr = TaskStateManager(
                self._store.data_dir, enabled=self._task_tracking
            )
        else:
            self._task_mgr = TaskStateManager(
                Path("."), enabled=False
            )  # 内存模式

        # 启动时扫描未完成任务
        if self._task_tracking:
            all_pending = self._task_mgr.scan_all_pending()
            if all_pending:
                total = sum(len(v) for v in all_pending.values())
                logger.warning(
                    f"[SubAgentSession] ⚠️ 发现 {total} 个未完成的任务 "
                    f"（分布在 {len(all_pending)} 个会话中）"
                )
                for sid, tasks in all_pending.items():
                    for t in tasks:
                        logger.warning(
                            f"[SubAgentSession]   PENDING: "
                            f"{t.get('subagent_name', '?')} "
                            f"@{sid[:16]}... "
                            f"input={t.get('input', '')[:80]}"
                        )
            else:
                logger.info("[SubAgentSession] 启动扫描：无未完成任务")

        # 读取主Agent工具没收配置
        self._strip_tools = cfg.get("strip_main_agent_tools", False)

        await self._apply_patch()

        logger.info(
            f"[SubAgentSession] Initialized v1.2.0. "
            f"persist={self._store.persist_to_disk} "
            f"max_turns={self._store.max_turns} "
            f"timeout={self._store.timeout_minutes}min "
            f"prune_threshold={self._store.prune_threshold_tokens}tok "
            f"task_tracking={self._task_tracking} "
            f"strip_tools={self._strip_tools}"
        )

    @filter.on_llm_request()
    async def strip_main_agent_tools(self, event, req) -> None:
        """没收主 Agent 的所有工具，仅保留 transfer_to_* 子代理调度工具。

        开启后主 Agent 无法直接使用 shell、web_search、文件读写等原生工具，
        只能通过 transfer_to_researcher / transfer_to_engineer 调度子代理。
        """
        if not self._strip_tools:
            return

        mgr = self.context.get_llm_tool_manager()
        tool_set = ToolSet()

        source = req.func_tool
        if source is None:
            source = mgr.get_full_tool_set()
        elif hasattr(source, "get_full_tool_set"):
            source = source.get_full_tool_set()

        for tool in getattr(source, "tools", []):
            if not getattr(tool, "active", True):
                continue
            if tool.name.startswith("transfer_to_"):
                tool_set.add_tool(tool)

        req.func_tool = tool_set

        if self._debug:
            logger.debug(
                f"[SubAgentSession] 主Agent工具已没收，仅保留: {tool_set.names()}"
            )

    async def _apply_patch(self) -> None:
        """应用 monkey-patch 到 FunctionToolExecutor._execute_handoff。"""
        from astrbot.core.astr_agent_tool_exec import FunctionToolExecutor

        store = self._store
        task_mgr = self._task_mgr
        debug = self._debug
        task_tracking = self._task_tracking

        @classmethod
        async def patched_execute_handoff(
            cls,
            tool,
            run_context,
            *,
            image_urls_prepared: bool = False,
            **tool_args,
        ):
            """包装后的 _execute_handoff：注入历史上下文、追踪任务状态、捕获新上下文。"""
            is_background = image_urls_prepared

            event = run_context.context.event
            session_id = event.unified_msg_origin if event else "unknown"
            subagent_name = tool.agent.name

            ctx = run_context.context.context
            event_obj = run_context.context.event
            umo = event_obj.unified_msg_origin if event_obj else ""

            # ── 任务状态追踪：创建任务 ──
            task_id = None
            if task_tracking and not is_background:
                task_input = tool_args.get("input", "") or ""
                task_id = await task_mgr.create_task(
                    session_id, subagent_name, task_input
                )

            # ── 构建 contexts ──
            contexts = []
            dialogs = tool.agent.begin_dialogs
            if dialogs:
                for dialog in dialogs:
                    try:
                        contexts.append(
                            dialog if isinstance(dialog, Message)
                            else Message.model_validate(dialog)
                        )
                    except Exception:
                        continue

            # 注入之前的子代理对话历史
            if not is_background:
                prev_msgs = await store.get(session_id, subagent_name)
                if prev_msgs:
                    contexts.extend(prev_msgs)
                    if debug:
                        logger.debug(
                            f"[SubAgentSession] Injected {len(prev_msgs)} "
                            f"previous messages for {subagent_name}"
                        )

            # ── 检测上次会话的未完成任务（v1.2.0） ──
            if task_tracking and not is_background:
                pending_tasks = task_mgr.scan_pending_for_session(session_id)
                # 过滤掉当前任务自身
                pending_tasks = [
                    t for t in pending_tasks if t.get("task_id") != task_id
                ]
                if pending_tasks:
                    task_list = "\n".join(
                        f"  - [{t.get('subagent_name', '?')}] "
                        f"{t.get('input', '')[:100]}"
                        for t in pending_tasks
                    )
                    warning_msg = (
                        f"⚠️ 【系统警告】检测到上次会话中断时，有 {len(pending_tasks)} 个"
                        f"子代理任务未完成就被丢弃：\n{task_list}\n\n"
                        f"这可能是主 Agent 提前结束对话导致的。"
                        f"如果这些任务仍需执行，请在本次会话中重新安排。"
                    )
                    contexts.insert(
                        0, Message(role="system", content=warning_msg)
                    )
                    logger.warning(
                        f"[SubAgentSession] ⚠️ 向子代理 {subagent_name} "
                        f"注入 {len(pending_tasks)} 条未完成任务警告"
                    )

            # ── 构建 toolset ──
            toolset = FunctionToolExecutor._build_handoff_toolset(
                run_context, tool.agent.tools
            )
            logger.info(
                f"[SubAgentSession] DEBUG {subagent_name}: "
                f"agent.tools={tool.agent.tools}, "
                f"toolset_names={toolset.names() if toolset else 'None'}"
            )

            # ── provider 解析 ──
            prov_id = (
                getattr(tool, "provider_id", None)
                or await ctx.get_current_chat_provider_id(umo)
            )

            prov_settings = ctx.get_config(umo=umo).get(
                "provider_settings", {}
            )
            agent_max_step = int(prov_settings.get("max_agent_step", 30))
            stream = prov_settings.get("streaming_response", False)

            # ── 创建捕获钩子 ──
            hooks = SessionCaptureHooks(
                store=store,
                session_id=session_id,
                subagent_name=subagent_name,
                debug=debug,
            )

            # ── 执行子代理 ──
            error_msg = ""
            try:
                image_urls = tool_args.get("image_urls")
                if not is_background:
                    image_urls = (
                        await FunctionToolExecutor._collect_handoff_image_urls(
                            run_context, image_urls
                        )
                    )

                llm_resp = await ctx.tool_loop_agent(
                    event=event_obj,
                    chat_provider_id=prov_id,
                    prompt=tool_args.get("input"),
                    image_urls=image_urls or [],
                    system_prompt=tool.agent.instructions,
                    tools=toolset,
                    contexts=contexts if contexts else None,
                    max_steps=agent_max_step,
                    tool_call_timeout=run_context.tool_call_timeout,
                    stream=stream,
                    agent_hooks=hooks,
                )

                # ── 保存捕获的上下文 ──
                if not is_background and hooks.captured_messages:
                    filtered = [
                        m for m in hooks.captured_messages if m.role != "system"
                    ]
                    await store.save(session_id, subagent_name, filtered)
                    if debug:
                        logger.debug(
                            f"[SubAgentSession] Stored {len(filtered)} messages "
                            f"for {subagent_name}"
                        )

                # ── 任务完成 ──
                if task_id:
                    await task_mgr.update_task(task_id, session_id, "completed")

                import mcp
                yield mcp.types.CallToolResult(
                    content=[
                        mcp.types.TextContent(
                            type="text", text=llm_resp.completion_text
                        )
                    ]
                )

            except Exception as exc:
                error_msg = str(exc)
                # ── 任务失败 ──
                if task_id:
                    await task_mgr.update_task(
                        task_id, session_id, "failed", error_msg
                    )
                logger.error(
                    f"[SubAgentSession] 子代理 {subagent_name} 执行失败: {exc}"
                )
                raise

        # 替换原始方法
        self._original_execute_handoff = (
            FunctionToolExecutor._execute_handoff
        )
        FunctionToolExecutor._execute_handoff = patched_execute_handoff

        logger.info(
            "[SubAgentSession] Monkey-patch applied to _execute_handoff "
            "(v1.2.0 with task tracking)."
        )

    async def terminate(self) -> None:
        """卸载时恢复原始方法并清理资源。"""
        if self._original_execute_handoff is not None:
            from astrbot.core.astr_agent_tool_exec import FunctionToolExecutor

            FunctionToolExecutor._execute_handoff = (
                self._original_execute_handoff
            )
            logger.info("[SubAgentSession] Monkey-patch restored.")

        if self._store:
            self._store.cleanup_locks()
            if not self._store.persist_to_disk:
                self._store._store.clear()
