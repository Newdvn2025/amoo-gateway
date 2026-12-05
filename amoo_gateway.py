#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""通过已授权的 ADB 连接，为 STEPX Neo 的 Amoo 提供本地 OpenAI 兼容接口。"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import select
import socket
import struct
import subprocess
import sys
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit
from typing import Any, Dict, List, Optional, Tuple

VERSION = "1.0.0"
MAX_FRAME = 16 * 1024 * 1024

# Amoo 一轮对话的终态。只有看到这些 stopReason 才算回复完整。
TERMINAL_STOP_REASONS = {
    "stop", "end_turn", "error", "aborted", "cancelled", "length",
    "tracking_limit", "task_delivered", "completed", "done", "finished",
    "stop_sequence",
}

MODEL_AGENT = "amoo"          # 真 Amoo 智能体（有记忆、会调手机能力）
MODEL_AGENT_ALIAS = "amoo-agent"


def log(msg: str, *args: Any) -> None:
    sys.stderr.write("[amoo-gateway] " + (msg % args if args else msg) + "\n")
    sys.stderr.flush()


# --------------------------------------------------------------------------
# adb
# --------------------------------------------------------------------------

class Adb:
    def __init__(self, adb_path: str = "adb", serial: Optional[str] = None):
        self.adb_path = adb_path
        self.serial = serial

    def run(self, *args: str, timeout: int = 60) -> Tuple[str, str, int]:
        cmd = [self.adb_path]
        if self.serial:
            cmd += ["-s", self.serial]
        cmd += list(args)
        try:
            p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        except FileNotFoundError:
            raise RuntimeError(f"找不到 adb：{self.adb_path}。装一下 android-platform-tools。")
        except subprocess.TimeoutExpired:
            raise RuntimeError(f"adb 超时：{' '.join(args)}")
        return p.stdout.strip(), p.stderr.strip(), p.returncode

    def pick_device(self) -> str:
        """确定唯一在线设备；有多个时必须用 --serial 指定。"""
        out, _err, _rc = self.run("devices", "-l")
        devices = []
        for line in out.splitlines()[1:]:
            line = line.strip()
            if not line:
                continue
            parts = line.split()
            if len(parts) < 2:
                continue
            if parts[1] != "device":
                continue
            devices.append(parts[0])
        if not devices:
            raise RuntimeError(
                "没有已授权的手机。检查：数据线是否支持传输、手机上 USB 调试是否打开、"
                "是否在弹窗里点了「允许」。"
            )
        if self.serial:
            if self.serial not in devices:
                raise RuntimeError(f"指定的设备 {self.serial} 不在线：{devices}")
            return self.serial
        if len(devices) > 1:
            raise RuntimeError(f"有多台设备 {devices}，请用 --serial 指定一台。")
        self.serial = devices[0]
        return devices[0]

    def forward_agentbus(self) -> int:
        self.run("forward", "--remove-all")
        out, err, rc = self.run("forward", "tcp:0", "localabstract:agentbus")
        if rc != 0:
            raise RuntimeError(f"adb forward 失败：{err}")
        last = out.splitlines()[-1].strip() if out else ""
        try:
            return int(last.split(":")[-1])
        except ValueError:
            raise RuntimeError(f"无法解析 adb forward 输出：{out!r}")


# --------------------------------------------------------------------------
# AgentBus 客户端（协议 3：4 字节大端长度 + JSON）
# --------------------------------------------------------------------------

class AgentBusError(RuntimeError):
    pass


class AgentBus:
    def __init__(self, adb: Adb, verbose: bool = False):
        self.adb = adb
        self.verbose = verbose
        self.sock: Optional[socket.socket] = None
        self.port: Optional[int] = None
        self.version = ""
        self._io = threading.Lock()       # 一次 RPC = 一次 write+read，期间独占
        self._connect_lock = threading.Lock()

    # ---- 连接 ----
    def ensure(self) -> None:
        with self._connect_lock:
            if self.sock is not None:
                return
            self.adb.pick_device()
            self.port = self.adb.forward_agentbus()
            sock = socket.create_connection(("127.0.0.1", self.port), timeout=20)
            sock.setblocking(False)
            self.sock = sock
            try:
                hello = self.call("connect", {
                    "minProtocol": 3,
                    "maxProtocol": 3,
                    "role": "channel",
                    "client": {
                        "id": "magpie-gateway-%016x" % (uuid.uuid4().int & 0xFFFFFFFFFFFFFFFF),
                        "displayName": "Magpie Gateway",
                        "version": VERSION,
                        "platform": sys.platform,
                    },
                }, timeout=30)
            except Exception:
                self.close()
                raise
            if hello.get("protocol") != 3:
                self.close()
                raise AgentBusError(f"手机的 Amoo 后台协议不是 3：{hello}")
            self.version = (hello.get("server") or {}).get("version", "")
            if self.verbose:
                log("connected: port=%s agentbus=%s", self.port, self.version)

    def close(self) -> None:
        if self.sock is not None:
            try:
                self.sock.close()
            except Exception:
                pass
            self.sock = None

    # ---- 帧读写 ----
    def _recv_exact(self, n: int, deadline: float) -> bytes:
        assert self.sock is not None
        buf = b""
        while len(buf) < n:
            remain = deadline - time.time()
            if remain <= 0:
                raise TimeoutError("等待手机响应超时")
            r, _, _ = select.select([self.sock], [], [], min(remain, 0.5))
            if not r:
                continue
            chunk = self.sock.recv(n - len(buf))
            if not chunk:
                raise ConnectionError("Amoo 后台连接已关闭")
            buf += chunk
        return buf

    def _read_frame(self, deadline: float) -> Dict[str, Any]:
        (size,) = struct.unpack(">I", self._recv_exact(4, deadline))
        if size == 0 or size > MAX_FRAME:
            raise AgentBusError(f"非法帧长度 {size}")
        return json.loads(self._recv_exact(size, deadline).decode("utf-8"))

    def _write_frame(self, obj: Dict[str, Any]) -> None:
        assert self.sock is not None
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.sock.sendall(struct.pack(">I", len(body)) + body)

    # ---- RPC ----
    def call(self, method: str, params: Optional[Dict[str, Any]] = None,
             timeout: float = 60.0) -> Dict[str, Any]:
        with self._io:
            if self.sock is None:
                raise AgentBusError("未连接")
            rid = "magpie-%032x" % (uuid.uuid4().int & ((1 << 128) - 1))
            self._write_frame({"type": "req", "id": rid, "method": method,
                               "params": params or {}})
            deadline = time.time() + timeout
            while True:
                frame = self._read_frame(deadline)
                if frame.get("id") != rid:
                    # 事件推送（stepclaw.status.change / node.event 等）：只放行
                    if self.verbose:
                        log("event: %s", json.dumps(frame, ensure_ascii=False)[:200])
                    continue
                if frame.get("ok") is not True:
                    err = frame.get("error") or {}
                    raise AgentBusError(
                        f"{method} 被拒绝（{err.get('code', 'UNKNOWN')}）：{err.get('message', '')}")
                return frame.get("payload") or {}

    # ---- 断线重连 ----
    def reconnect(self) -> None:
        """手机侧空闲会关掉 socket；这里丢掉旧连接重建一次。"""
        self.close()
        self.ensure()

    def call_safe(self, method: str, params: Optional[Dict[str, Any]] = None,
                  timeout: float = 60.0) -> Dict[str, Any]:
        """只读/幂等 RPC：断线后重连并重试一次。"""
        try:
            return self.call(method, params, timeout)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError,
                ConnectionError, EOFError):
            if self.verbose:
                log("%s 断线，重连后重试一次", method)
            self.reconnect()
            return self.call(method, params, timeout)

    # ---- 语义方法 ----
    def list_sessions(self, limit: int = 500) -> List[Dict[str, Any]]:
        return self.call_safe("sessions.list", {"limit": limit}, timeout=30).get("sessions") or []

    def history(self, session_key: str, limit: int = 100) -> List[Dict[str, Any]]:
        payload = self.call_safe("chat.history",
                                 {"sessionId": session_key, "limit": limit}, timeout=30)
        return payload.get("messages") or []

    def create_session(self, key: str) -> str:
        payload = self.call_safe("sessions.reset", {"key": key, "reason": "new"}, timeout=30)
        return payload.get("key") or key

    def delete_session(self, key: str) -> None:
        self.call_safe("sessions.delete", {"key": key, "reason": "delete"}, timeout=15)

    def send(self, session_key: str, text: str, idem: Optional[str] = None) -> str:
        """发一条消息。idem 由调用方提供，断线重发时复用以避免重复投递。"""
        idem = idem or "magpie-%s" % uuid.uuid4().hex
        payload = self.call("chat.send", {
            "sessionId": session_key,
            "text": text,
            "attachments": [],
            "idempotencyKey": idem,
        }, timeout=30)
        if payload.get("accepted") is False:
            raise AgentBusError("Amoo 没有接受这条消息")
        return payload.get("runId") or idem


# --------------------------------------------------------------------------
# 一轮对话：发出去 → 轮询 history → 收终态
# --------------------------------------------------------------------------

def assistant_text(rows: List[Dict[str, Any]], run_id: str) -> str:
    """把属于本轮 run 的 assistant 片段按顺序拼起来（工具调用轮次文本为空）。"""
    out = []
    for row in rows:
        if row.get("role") != "assistant":
            continue
        if str(row.get("runId") or "") != run_id:
            continue
        text = row.get("text") or ""
        if text:
            out.append(text)
    return "".join(out)


def run_terminal(rows: List[Dict[str, Any]], run_id: str) -> Tuple[bool, Dict[str, Any]]:
    terminal, last = False, {}
    for row in rows:
        if row.get("role") != "assistant" or str(row.get("runId") or "") != run_id:
            continue
        last = row
        reason = str(row.get("stopReason") or "").lower()
        if reason in TERMINAL_STOP_REASONS:
            terminal = True
    return terminal, last


class AmooTurn:
    """一次 chat.send 的完整生命周期，支持边轮询边吐增量。"""

    def __init__(self, bus: AgentBus, session_key: str, text: str,
                 poll: float = 1.2, timeout: float = 300.0):
        self.bus = bus
        self.session_key = session_key
        self.text = text
        self.poll = poll
        self.timeout = timeout

    def __iter__(self):
        """逐段产出 (累计文本, 最终行 or None)。最后一段最终行非空。"""
        idem = "magpie-%s" % uuid.uuid4().hex
        try:
            run_id = self.bus.send(self.session_key, self.text, idem=idem)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError,
                ConnectionError, EOFError):
            # 断线：先看这条消息到底有没有落地，再决定要不要重发
            self.bus.reconnect()
            if any(str(r.get("runId") or "") == idem
                   for r in self.bus.history(self.session_key)):
                run_id = idem
            else:
                run_id = self.bus.send(self.session_key, self.text, idem=idem)
        except AgentBusError:
            # 会话可能被外部删掉了（手机端清理、换了账号）：重建一次再发
            self.bus.create_session(self.session_key)
            run_id = self.bus.send(self.session_key, self.text, idem=idem)
        deadline = time.time() + self.timeout
        emitted = ""
        while True:
            rows = self.bus.history(self.session_key, limit=100)
            current = assistant_text(rows, run_id)
            terminal, last = run_terminal(rows, run_id)
            if current != emitted or terminal:
                emitted = current
                yield current, (last if terminal else None)
            if terminal:
                return
            if time.time() > deadline:
                raise TimeoutError(
                    "Amoo 没有在超时时间内给出最终回复（可能是手机断网、Amoo 云连接离线，"
                    "或任务太长）。手机上打开 Amoo 看这一轮是否还在跑。")
            time.sleep(self.poll)

    def wait(self) -> Tuple[str, Dict[str, Any]]:
        text, last = "", {}
        for text, last in self:
            pass
        return text, (last or {})


# --------------------------------------------------------------------------
# 会话映射：同一个 OpenAI 对话 → 同一个 Amoo 会话
# --------------------------------------------------------------------------

class SessionRouter:
    """把 OpenAI 请求映射到手机上的 Amoo 会话。

    sticky（默认）：同一段对话（system + 首条 user）稳定映射到同一个 Amoo 会话，
    只有最后一条 user 消息会发过去——上下文由 Amoo 自己的会话记忆维持。
    new：每个请求开一个新会话（可配 --delete-after 用完删掉）。
    """

    def __init__(self, bus: AgentBus, mode: str = "sticky",
                 prefix: str = "magpie-", delete_after: bool = False):
        self.bus = bus
        self.mode = mode
        self.prefix = prefix
        self.delete_after = delete_after
        self._known: Optional[set] = None
        self._lock = threading.Lock()

    def _load_known(self) -> set:
        if self._known is None:
            keys = set()
            for row in self.bus.list_sessions():
                k = row.get("key") or row.get("id")
                if k:
                    keys.add(k)
            self._known = keys
            log("手机上现有 %d 个 Amoo 会话", len(keys))
        return self._known

    def key_for(self, system: str, first_user: str) -> str:
        basis = (system or "") + "\x00" + (first_user or "")
        digest = hashlib.sha256(basis.encode("utf-8")).hexdigest()[:16]
        return f"agent:main:{self.prefix}{digest}"

    def resolve(self, system: str, first_user: str) -> str:
        if self.mode == "new":
            key = f"agent:main:{self.prefix}{uuid.uuid4().hex}"
            return self.bus.create_session(key)
        key = self.key_for(system, first_user)
        with self._lock:
            known = self._load_known()
            if key not in known:
                self.bus.create_session(key)
                known.add(key)
        return key


# --------------------------------------------------------------------------
# OpenAI 协议适配
# --------------------------------------------------------------------------

def flatten_content(content: Any) -> str:
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts = []
        for item in content:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict):
                if item.get("type") in (None, "text") and isinstance(item.get("text"), str):
                    parts.append(item["text"])
                elif item.get("type") == "image_url":
                    parts.append("[图片]")
        return "".join(parts)
    return str(content)


def split_messages(messages: List[Dict[str, Any]]) -> Tuple[str, str, str]:
    """返回 (system 文本, 首条 user 文本, 最后一条 user 文本)。"""
    system_parts, users = [], []
    for msg in messages or []:
        role = msg.get("role")
        text = flatten_content(msg.get("content"))
        if role == "system":
            system_parts.append(text)
        elif role == "user":
            users.append(text)
    system = "\n".join(p for p in system_parts if p)
    first_user = users[0] if users else ""
    last_user = users[-1] if users else ""
    return system, first_user, last_user


def usage_from(last: Dict[str, Any]) -> Dict[str, int]:
    usage = last.get("usage") or {}
    prompt = int(usage.get("input") or usage.get("prompt_tokens") or 0)
    completion = int(usage.get("output") or usage.get("completion_tokens") or 0)
    total = int(usage.get("totalTokens") or (prompt + completion))
    return {"prompt_tokens": prompt, "completion_tokens": completion, "total_tokens": total}


# --------------------------------------------------------------------------
# HTTP 服务
# --------------------------------------------------------------------------

class Gateway:
    def __init__(self, bus: AgentBus, router: SessionRouter, pass_system: bool = False,
                 token: str = ""):
        self.bus = bus
        self.router = router
        self.pass_system = pass_system
        self.token = token or ""

    def build_prompt(self, messages: List[Dict[str, Any]]) -> Tuple[str, str, str]:
        system, first_user, last_user = split_messages(messages)
        if not last_user.strip():
            raise ValueError("最后一条 user 消息是空的")
        text = last_user
        if self.pass_system and system.strip():
            text = f"{system.strip()}\n\n---\n\n{last_user}"
        return system, first_user, text


def make_handler(gw: Gateway, verbose: bool):
    class Handler(BaseHTTPRequestHandler):
        server_version = "amoo-gateway/" + VERSION
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args: Any) -> None:
            if verbose:
                log("%s - %s", self.address_string(), fmt % args)

        # ---- 工具 ----
        def _json(self, code: int, obj: Any) -> None:
            body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _error(self, code: int, message: str, etype: str = "upstream_error") -> None:
            self._json(code, {"error": {"message": message, "type": etype}})

        def _authorized(self) -> bool:
            """挡住浏览器发起的跨站请求：任何本地网页都不能偷偷驱动这台手机。"""
            origin = self.headers.get("Origin")
            if origin:
                host = (urlsplit(origin).hostname or "").lower()
                if host not in ("127.0.0.1", "localhost", "::1"):
                    self._error(403, f"拒绝来自 {origin} 的跨站请求", "forbidden")
                    return False
            host_hdr = (self.headers.get("Host") or "").split(":")[0].strip().lower()
            if host_hdr and host_hdr not in ("127.0.0.1", "localhost", "::1"):
                self._error(403, f"拒绝非本机 Host: {host_hdr}（防 DNS rebinding）", "forbidden")
                return False
            if gw.token:
                auth = (self.headers.get("Authorization") or "").strip()
                if auth not in (f"Bearer {gw.token}", gw.token):
                    self._error(401, "缺少或错误的网关令牌", "unauthorized")
                    return False
            return True

        def _read_body(self) -> Dict[str, Any]:
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length) if length else b"{}"
            return json.loads(raw.decode("utf-8"))

        # ---- 路由 ----
        def do_GET(self) -> None:
            if not self._authorized():
                return
            path = self.path.split("?")[0].rstrip("/") or "/"
            if path in ("/v1/models", "/models"):
                return self._json(200, {
                    "object": "list",
                    "data": [
                        {"id": MODEL_AGENT, "object": "model", "owned_by": "stepx",
                         "name": "Amoo（手机原生智能体）"},
                        {"id": MODEL_AGENT_ALIAS, "object": "model", "owned_by": "stepx",
                         "name": "Amoo Agent"},
                    ],
                })
            if path in ("/health", "/v1/health"):
                try:
                    gw.bus.ensure()
                    return self._json(200, {"ok": True, "port": gw.bus.port,
                                            "agentbus": gw.bus.version})
                except Exception as exc:
                    return self._json(503, {"ok": False, "error": str(exc)})
            if path in ("/v1/amoo/sessions", "/amoo/sessions"):
                try:
                    rows = gw.bus.list_sessions()
                    return self._json(200, {"object": "list", "data": [
                        {"key": r.get("key"), "title": r.get("title"),
                         "updatedAt": r.get("updatedAt")} for r in rows]})
                except Exception as exc:
                    return self._error(502, str(exc))
            return self._error(404, f"未知路径 {self.path}", "not_found")

        def do_POST(self) -> None:
            if not self._authorized():
                return
            path = self.path.split("?")[0].rstrip("/")
            if path not in ("/v1/chat/completions", "/chat/completions"):
                return self._error(404, f"未知路径 {self.path}", "not_found")
            try:
                body = self._read_body()
                messages = body.get("messages") or []
                system, first_user, prompt = gw.build_prompt(messages)
                stream = bool(body.get("stream"))
                model = body.get("model") or MODEL_AGENT
                session_key = gw.router.resolve(system, first_user)
                turn = AmooTurn(gw.bus, session_key, prompt)
                if stream:
                    return self._stream(turn, model, session_key)
                text, last = turn.wait()
                if not text.strip():
                    return self._error(
                        502, "Amoo 这一轮没有返回文字（可能被安全策略拦截或任务未完成）")
                self._json(200, {
                    "id": "chatcmpl-amoo-" + uuid.uuid4().hex[:24],
                    "object": "chat.completion",
                    "created": int(time.time()),
                    "model": last.get("model") or model,
                    "choices": [{
                        "index": 0,
                        "message": {"role": "assistant", "content": text},
                        "finish_reason": "stop",
                    }],
                    "usage": usage_from(last),
                    "amoo": {"session": session_key, "runId": last.get("runId")},
                })
            except TimeoutError as exc:
                return self._error(504, str(exc), "timeout")
            except ValueError as exc:
                return self._error(400, str(exc), "invalid_request")
            except Exception as exc:
                return self._error(502, f"{type(exc).__name__}: {exc}")

        def _stream(self, turn: AmooTurn, model: str, session_key: str) -> None:
            cid = "chatcmpl-amoo-" + uuid.uuid4().hex[:24]
            created = int(time.time())
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "close")
            self.end_headers()
            self.close_connection = True

            def emit(delta: Dict[str, Any], finish: Optional[str] = None) -> None:
                chunk = {
                    "id": cid, "object": "chat.completion.chunk", "created": created,
                    "model": model,
                    "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
                }
                self.wfile.write(("data: " + json.dumps(chunk, ensure_ascii=False) + "\n\n")
                                 .encode("utf-8"))
                self.wfile.flush()

            try:
                emit({"role": "assistant", "content": ""})
                sent = ""
                last: Dict[str, Any] = {}
                for current, final in turn:
                    if current.startswith(sent):
                        piece = current[len(sent):]
                    else:  # 极端情况下历史被改写：整段重发
                        piece = current
                    sent = current
                    if piece:
                        emit({"content": piece})
                    if final is not None:
                        last = final
                emit({}, "stop")
                usage = usage_from(last)
                self.wfile.write(("data: " + json.dumps({
                    "id": cid, "object": "chat.completion.chunk", "created": created,
                    "model": last.get("model") or model, "choices": [],
                    "usage": usage,
                    "amoo": {"session": session_key},
                }, ensure_ascii=False) + "\n\n").encode("utf-8"))
                self.wfile.write(b"data: [DONE]\n\n")
                self.wfile.flush()
            except Exception as exc:
                try:
                    self.wfile.write(("data: " + json.dumps(
                        {"error": {"message": str(exc), "type": "upstream_error"}},
                        ensure_ascii=False) + "\n\n").encode("utf-8"))
                    self.wfile.write(b"data: [DONE]\n\n")
                    self.wfile.flush()
                except Exception:
                    pass

    return Handler


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------

def build_stack(args: argparse.Namespace) -> Tuple[AgentBus, SessionRouter, Gateway]:
    adb = Adb(adb_path=args.adb, serial=args.serial)
    bus = AgentBus(adb, verbose=args.verbose)
    router = SessionRouter(bus, mode=args.mode, prefix=args.session_prefix,
                           delete_after=args.delete_after)
    gw = Gateway(bus, router, pass_system=args.pass_system, token=args.token)
    return bus, router, gw


def selftest(args: argparse.Namespace) -> int:
    bus, router, gw = build_stack(args)
    try:
        bus.ensure()
        log("已连接：端口 %s，agentbus %s", bus.port, bus.version)
        sessions = bus.list_sessions(limit=5)
        log("会话数（前 5）：%s", [s.get("title") or s.get("key") for s in sessions])
        key = router.resolve("", "amoo-gateway selftest %s" % uuid.uuid4().hex)
        log("自检会话：%s", key)
        t0 = time.time()
        turn = AmooTurn(bus, key, "只回复两个字：收到", timeout=args.timeout)
        text, last = turn.wait()
        log("回复：%r（%.1fs，model=%s）", text, time.time() - t0, last.get("model"))
        try:
            bus.delete_session(key)
            log("已删除自检会话")
        except Exception as exc:
            log("删除自检会话失败（可手动在手机上删）：%s", exc)
        return 0 if text.strip() else 1
    except Exception as exc:
        log("自检失败：%s", exc)
        return 1
    finally:
        bus.close()


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(
        description="把 STEPX Neo 手机里的 Amoo 暴露成本地 OpenAI 兼容接口")
    ap.add_argument("--host", default="127.0.0.1", help="监听地址（默认只本机）")
    ap.add_argument("--port", type=int, default=18800, help="监听端口（默认 18800）")
    ap.add_argument("--adb", default=os.environ.get("ADB", "adb"), help="adb 可执行文件路径")
    ap.add_argument("--serial", default=None, help="设备序列号（多台设备时必填）")
    ap.add_argument("--mode", choices=["sticky", "new"], default="sticky",
                    help="sticky=同一段对话复用同一 Amoo 会话（默认）；new=每个请求新会话")
    ap.add_argument("--session-prefix", default="magpie-",
                    help="新建 Amoo 会话的 key 前缀（默认 magpie-）")
    ap.add_argument("--delete-after", action="store_true",
                    help="new 模式下用完删除会话")
    ap.add_argument("--pass-system", action="store_true",
                    help="把 OpenAI 的 system 提示词拼在用户消息前面（默认丢弃）")
    ap.add_argument("--timeout", type=float, default=300.0, help="单轮等待上限秒数")
    ap.add_argument("--poll", type=float, default=1.2, help="轮询 history 的间隔秒数")
    ap.add_argument("--token", default=os.environ.get("AMOO_GATEWAY_TOKEN"),
                    help="网关令牌；客户端用 Authorization: Bearer <token> 带上")
    ap.add_argument("--selftest", action="store_true", help="只跑一次往返自检")
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args(argv)

    if args.selftest:
        return selftest(args)
    if args.host != "127.0.0.1":
        ap.error("网关仅监听 127.0.0.1")
    if not args.token:
        ap.error("请设置 AMOO_GATEWAY_TOKEN 或传入 --token")

    bus, router, gw = build_stack(args)
    try:
        bus.ensure()
        log("手机已连接，Amoo AgentBus %s", bus.version)
    except Exception as exc:
        log("启动时连不上手机：%s（服务仍会启动，请求到来时再重试）", exc)

    server = ThreadingHTTPServer((args.host, args.port), make_handler(gw, args.verbose))
    server.daemon_threads = True
    log("监听 http://%s:%d/v1  ·  模型 id: %s  ·  Ctrl-C 停止",
        args.host, args.port, MODEL_AGENT)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log("已停止")
    finally:
        server.server_close()
        bus.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
