"""TRAE 国服客户端：登录换票、模型目录、积分和 OpenAI 兼容聊天。

协议来自 TraeWork2API Android（jiunianyyds/traework2api-android，MIT）。
代鱼通过 bind_android 使用原生 V5/V3。未绑定的独立桌面网关保留原有行为。
工具调用交回客户端，本进程不执行工具。
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import secrets
import threading
import time
import uuid
from collections import OrderedDict

import requests

from .document import Document, _token_expiry
from .upstream import STREAM_TIMEOUT, TIMEOUT, UpstreamError

HOST = "https://trae-api-cn.mchost.guru"
UG = "https://api.trae.cn"
OAUTH = "https://api.trae.com.cn"
APP_ID = "6eefa01c-1036-4c7e-9ca5-d891f63bfcd8"
CLIENT_ID = "en1oxy7wnw8j9n"
IDE_VERSION = "0.1.43"
IDE_CODE = "20261201"
AGENT_VERSION = "3.4.38"
AGENT_CODE = "20261216"
V3_CODE = "20261124"
MAIN_FUNCTION = "solo_work_remote"
AGENT_FUNCTION = "solo_agent"
V3_HOST = "https://api5-normal.mchost.guru"
V3_KEY = bytes.fromhex("6195f24ca4d430f8a4833de7db8dac37d148a084e7464a351ffa68585c16b955")
MODEL_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
RENEW_AHEAD = 7 * 86400
_LOCK = threading.Lock()
_MODELS: dict[str, tuple[float, list]] = {}


def _device_stream(uid: str, salt: str, size: int) -> bytes:
    data = f"{salt}:{uid}".encode()
    out = bytearray()
    i = 0
    while len(out) < size:
        out.extend(hashlib.sha256(data + i.to_bytes(4, "big")).digest())
        i += 1
    return bytes(out[:size])


def device_id(uid: str) -> str:
    raw = _device_stream(uid, "devid", 16)
    return "".join(str(b % 10) for b in raw[:15])


def machine_id(uid: str) -> str:
    return hashlib.sha256(f"trae-cn-machine\0\0{uid}".encode()).hexdigest()


def session_id(uid: str) -> str:
    return _device_stream(uid, "sess", 32).hex()


def market_user_id(uid: str) -> str:
    raw = bytearray(_device_stream(uid, "market", 16))
    raw[6] = (raw[6] & 0x0F) | 0x40
    raw[8] = (raw[8] & 0x3F) | 0x80
    text = raw.hex()
    return f"{text[:8]}-{text[8:12]}-{text[12:16]}-{text[16:20]}-{text[20:]}"


def _headers(token: str, uid: str, stream: bool) -> dict:
    headers = {
        "Accept": "text/event-stream" if stream else "application/json",
        "Content-Type": "application/json",
        "User-Agent": f"Trae/{IDE_VERSION}",
        "Authorization": f"Cloud-IDE-JWT {token}",
        "X-Cloudide-Token": token,
        "X-Ide-Token": token,
        "X-App-Id": APP_ID,
        "X-App-Version": "default",
        "X-Ide-Version": IDE_VERSION,
        "X-Ide-Version-Code": IDE_CODE,
        "X-App-Version-Code": IDE_CODE,
        "X-Ide-Version-Type": "stable",
        "X-Device-Type": "windows",
        "X-OS-Version": "Windows 11 Pro",
        "X-Device-Brand": "83DG",
        "Request-Traffic-Type": "prod",
    }
    if uid:
        headers["X-Uid"] = uid
        headers["X-Device-Id"] = device_id(uid)
    return headers


def _agent_headers(token: str, uid: str) -> dict:
    return {
        "Authorization": f"Cloud-IDE-JWT {token}",
        "X-Cloudide-Token": token,
        "X-Ide-Token": token,
        "X-Uid": uid,
        "X-Device-Id": device_id(uid),
        "X-Machine-Id": machine_id(uid),
        "X-App-Id": APP_ID,
        "App-Version": AGENT_VERSION,
        "X-App-Version": AGENT_VERSION,
        "X-Ide-Version": AGENT_VERSION,
        "X-Ide-Version-Code": AGENT_CODE,
        "X-App-Version-Code": AGENT_CODE,
        "X-Ide-Version-Type": "stable",
        "X-Device-Type": "windows",
        "X-OS-Version": "Windows 11 Pro",
        "X-Device-Brand": "83DG",
        "Request-Traffic-Type": "prod",
        "User-Agent": "TraeClient/TTNet",
        "X-Plugin-Channel": "stable_cn",
        "Package-Type": "stable_cn",
        "X-User-Region": "CN",
        "X-Ide-Function": "chat_v3",
        "X-Harness": "1",
        "X-Agent-Host-Type": "0",
        "X-Lgw-Req-Sdk-Type": "3",
        "X-Bridge-Transport": "http",
        "X-Lscbd-Aid": "787976",
        "X-Lscbd-Platform": "windows",
        "X-Ss-Dp": "787976",
        "X-Ahanet-Timeout": "86400",
        "Content-Type": "application/json",
        "Accept": "text/event-stream",
        "X-Request-Id": str(uuid.uuid4()),
        "X-Trae-Request-Id": str(uuid.uuid4()),
        "X-Custom-Trace-Id": uuid.uuid4().hex,
    }


class _Response:
    """把已经生成的 OpenAI SSE 交给现有网关消费。"""

    def __init__(self, lines: list[str]):
        self.status_code = 200
        self.ok = True
        self.headers = {"content-type": "text/event-stream"}
        self._lines = lines

    def close(self):
        return None

    @property
    def text(self):
        return ""

    def iter_lines(self, decode_unicode=True, **_kw):
        yield from self._lines

    def iter_content(self, chunk_size=None, **_kw):
        for line in self._lines:
            yield (line + "\n\n").encode()


def _chunk(model: str, delta: dict, finish=None, usage=None) -> str:
    choice = {"index": 0, "delta": delta}
    if finish:
        choice["finish_reason"] = finish
    body = {"id": f"chatcmpl-{uuid.uuid4().hex[:16]}", "object": "chat.completion.chunk",
            "created": int(time.time()), "model": model, "choices": [choice]}
    if usage:
        body["usage"] = usage
    return "data: " + json.dumps(body, ensure_ascii=False, separators=(",", ":"))


def _error_lines(model: str, message: str, code: str) -> list[str]:
    body = {"error": {"message": message, "type": "api_error", "code": code}}
    return ["data: " + json.dumps(body, ensure_ascii=False), "data: [DONE]"]


def _content_text(value) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, list):
        return "".join(part.get("text", "") for part in value
                       if isinstance(part, dict) and isinstance(part.get("text"), str))
    return ""


def _prepare(payload: dict, function: str) -> dict:
    body = json.loads(json.dumps(payload, ensure_ascii=False))
    model = str(body.get("model") or "").strip()
    if not MODEL_RE.fullmatch(model):
        raise UpstreamError(400, "invalid_model", "模型名不在当前目录。")
    body["stream"] = True
    body["function"] = function
    body["config_name"] = model
    body.setdefault("session_id", uuid.uuid4().hex)
    for message in body.get("messages") or []:
        if not isinstance(message, dict):
            continue
        if message.get("role") == "assistant" and isinstance(message.get("tool_calls"), list):
            kept = []
            for call in message["tool_calls"]:
                if not isinstance(call, dict):
                    continue
                fn = call.pop("function", None)
                if isinstance(fn, dict):
                    call["function_call"] = fn
                name = ((call.get("function_call") or {}).get("name") or "").strip()
                if name:
                    kept.append(call)
            if kept:
                message["tool_calls"] = kept
            else:
                message.pop("tool_calls", None)
        if isinstance(message.get("content"), str):
            message["content"] = [{"type": "text", "text": message["content"]}]
    tools = body.get("tools")
    if isinstance(tools, list):
        kept = []
        for tool in tools:
            fn = tool.get("function") if isinstance(tool, dict) else None
            if not isinstance(fn, dict):
                continue
            if isinstance(fn.get("parameters"), dict):
                fn["parameters"] = json.dumps(fn["parameters"], ensure_ascii=False, separators=(",", ":"))
            kept.append(tool)
        if kept:
            body["tools"] = kept
        else:
            body.pop("tools", None)
    choice = body.get("tool_choice")
    if choice == "none" or (isinstance(choice, dict) and choice.get("type") == "none"):
        body.pop("tool_choice", None)
        body.pop("tools", None)
    return body


def _parse_sse(text: str):
    event, data = "", []
    for raw in text.splitlines():
        if raw == "":
            if event:
                yield event, "".join(data)
            event, data = "", []
            continue
        if raw.startswith("event:"):
            event = raw[6:].strip()
        elif raw.startswith("data:"):
            data.append(raw[5:])
    if event:
        yield event, "".join(data)


def _solo_once(body: dict, token: str, uid: str, function: str) -> tuple[list[str] | None, str | None]:
    sent = dict(body)
    sent["function"] = function
    sent["session_id"] = body.get("session_id") or uuid.uuid4().hex
    try:
        resp = requests.post(HOST + "/api/agent/v3/llm_utils_chat", json=sent,
                             headers=_headers(token, uid, True), timeout=STREAM_TIMEOUT, stream=True)
    except requests.RequestException as exc:
        raise UpstreamError(502, "upstream_transport_error", "TRAE 连接中断。") from exc
    if not resp.ok:
        raw = resp.text[:2048]
        resp.close()
        try:
            code = json.loads(raw).get("code")
        except ValueError:
            code = None
        if code == 4011:
            return None, "rate"
        if resp.status_code in (401, 403):
            raise UpstreamError(401, "upstream_auth_expired", "TRAE 登录已失效，请重新授权。", upstream_status=resp.status_code)
        raise UpstreamError(502, "upstream_error", f"TRAE 返回 HTTP {resp.status_code}。", upstream_status=resp.status_code)
    lines, wrote, usage, saw_tool = [], False, None, False
    model = body["model"]
    try:
        pending = ""
        for chunk in resp.iter_content(chunk_size=None):
            if not chunk:
                continue
            pending += chunk.decode("utf-8", "replace")
            while "\n\n" in pending:
                block, pending = pending.split("\n\n", 1)
                for event, data in _parse_sse(block + "\n\n"):
                    try:
                        obj = json.loads(data) if data else {}
                    except ValueError:
                        obj = {}
                    if event == "output":
                        delta = {}
                        if obj.get("response"):
                            delta["content"] = obj["response"]
                        if isinstance(obj.get("reasoning_content"), str) and obj["reasoning_content"]:
                            delta["reasoning_content"] = obj["reasoning_content"]
                        calls = obj.get("tool_calls")
                        if calls:
                            delta["tool_calls"] = calls
                            saw_tool = True
                        if delta:
                            wrote = True
                            lines.append(_chunk(model, delta))
                    elif event == "token_usage" and isinstance(obj, dict):
                        usage = obj
                    elif event == "error":
                        code = str(obj.get("code") or "")
                        return None, code
                    elif event == "done":
                        lines.append(_chunk(model, {}, "tool_calls" if saw_tool else (obj.get("finish_reason") or "stop"), usage))
                        lines.append("data: [DONE]")
                        return lines, None
    finally:
        resp.close()
    if wrote:
        lines.append("data: [DONE]")
        return lines, None
    return None, "empty"


def _aesgcm(key: bytes, nonce: bytes, data: bytes, aad: bytes, decrypt: bool) -> bytes:
    """AES-256-GCM via the runtime libcrypto. Pointers stay typed so ctypes does not segfault."""
    import ctypes
    import ctypes.util
    lib = ctypes.CDLL(ctypes.util.find_library("crypto") or "libcrypto.so.3")
    void = ctypes.c_void_p
    cint = ctypes.c_int
    lib.EVP_CIPHER_CTX_new.argtypes = []
    lib.EVP_CIPHER_CTX_new.restype = void
    lib.EVP_CIPHER_CTX_free.argtypes = [void]
    lib.EVP_CIPHER_CTX_free.restype = None
    lib.EVP_aes_256_gcm.argtypes = []
    lib.EVP_aes_256_gcm.restype = void
    lib.EVP_EncryptInit_ex.argtypes = [void, void, void, ctypes.c_char_p, ctypes.c_char_p]
    lib.EVP_EncryptInit_ex.restype = cint
    lib.EVP_DecryptInit_ex.argtypes = [void, void, void, ctypes.c_char_p, ctypes.c_char_p]
    lib.EVP_DecryptInit_ex.restype = cint
    lib.EVP_CIPHER_CTX_ctrl.argtypes = [void, cint, cint, void]
    lib.EVP_CIPHER_CTX_ctrl.restype = cint
    lib.EVP_CipherUpdate.argtypes = [void, void, ctypes.POINTER(cint), void, cint]
    lib.EVP_CipherUpdate.restype = cint
    lib.EVP_CipherFinal_ex.argtypes = [void, void, ctypes.POINTER(cint)]
    lib.EVP_CipherFinal_ex.restype = cint

    def pointer(blob: bytes):
        buf = ctypes.create_string_buffer(blob, len(blob))
        return buf, ctypes.cast(buf, void)

    ctx = lib.EVP_CIPHER_CTX_new()
    if not ctx:
        raise RuntimeError("aes")
    try:
        init = lib.EVP_DecryptInit_ex if decrypt else lib.EVP_EncryptInit_ex
        if init(ctx, lib.EVP_aes_256_gcm(), None, None, None) != 1:
            raise RuntimeError("aes-init")
        if lib.EVP_CIPHER_CTX_ctrl(ctx, 0x9, len(nonce), None) != 1:
            raise RuntimeError("aes-iv")
        key_buf, _key_p = pointer(key)
        nonce_buf, _nonce_p = pointer(nonce)
        if init(ctx, None, None, ctypes.cast(key_buf, ctypes.c_char_p), ctypes.cast(nonce_buf, ctypes.c_char_p)) != 1:
            raise RuntimeError("aes-key")
        if aad:
            aad_buf, aad_p = pointer(aad)
            produced = cint()
            if lib.EVP_CipherUpdate(ctx, None, ctypes.byref(produced), aad_p, len(aad)) != 1:
                raise RuntimeError("aes-aad")
        body = data
        if decrypt:
            if len(data) < 16:
                raise RuntimeError("aes-tag")
            body, tag = data[:-16], data[-16:]
            tag_buf, tag_p = pointer(tag)
            if lib.EVP_CIPHER_CTX_ctrl(ctx, 0x11, 16, tag_p) != 1:
                raise RuntimeError("aes-tag")
        out = ctypes.create_string_buffer(len(body) + 32)
        produced = cint()
        body_buf, body_p = pointer(body) if body else (None, None)
        if lib.EVP_CipherUpdate(ctx, ctypes.cast(out, void), ctypes.byref(produced), body_p, len(body)) != 1:
            raise RuntimeError("aes-update")
        size = produced.value
        tail = ctypes.create_string_buffer(32)
        if lib.EVP_CipherFinal_ex(ctx, ctypes.cast(tail, void), ctypes.byref(produced)) != 1:
            raise RuntimeError("aes-final")
        result = out.raw[:size] + tail.raw[:produced.value]
        if not decrypt:
            tag_buf = ctypes.create_string_buffer(16)
            if lib.EVP_CIPHER_CTX_ctrl(ctx, 0x10, 16, ctypes.cast(tag_buf, void)) != 1:
                raise RuntimeError("aes-read-tag")
            result += tag_buf.raw
        return result
    finally:
        lib.EVP_CIPHER_CTX_free(ctx)


def _seal(plain: str) -> tuple[str, str, str]:
    salt, nonce = os.urandom(8), os.urandom(12)
    key = bytearray(V3_KEY)
    for i, value in enumerate(salt):
        key[i] ^= value
    at = str(int(time.time()))
    blob = nonce + _aesgcm(bytes(key), nonce, plain.encode(), at.encode(), False)
    return base64.b64encode(blob).decode(), salt.hex(), at


def _unseal(body: str, pin: str, at: str) -> str:
    salt = bytes.fromhex(pin)
    key = bytearray(V3_KEY)
    for i, value in enumerate(salt):
        key[i] ^= value
    blob = base64.b64decode(body)
    return _aesgcm(bytes(key), blob[:12], blob[12:], at.encode(), True).decode()


def _v5_prompt(payload: dict) -> str:
    lines = []
    for message in payload.get("messages") or []:
        if not isinstance(message, dict):
            continue
        role = message.get("role") or "user"
        text = _content_text(message.get("content")).strip()
        if text:
            lines.append(f"{role}: {text}")
    return "\n".join(lines)[-120000:]


def _v5_once(payload: dict, token: str, uid: str) -> tuple[list[str] | None, str | None]:
    model = payload["model"]
    body = {
        "agent_type": "solo_agent_remote", "mode_type": 2, "model_name": model,
        "user_message_id": "m_" + secrets.token_hex(8),
        "messages": [{"role": "user", "content": [{"type": "text", "text": _v5_prompt(payload)}]}],
    }
    sealed, pin, at = _seal(json.dumps(body, ensure_ascii=False))
    headers = _agent_headers(token, uid)
    headers.update({"X-Request-Pin": pin, "X-Requested-At": at, "X-Requested-At-Ms": str(int(time.time() * 1000))})
    try:
        resp = requests.post(HOST + "/api/agent/v5/generate", data=sealed.encode(),
                             headers=headers, timeout=STREAM_TIMEOUT, stream=True)
    except requests.RequestException as exc:
        raise UpstreamError(502, "upstream_transport_error", "TRAE agent-v5 连接中断。") from exc
    if not resp.ok:
        resp.close()
        return None, f"http:{resp.status_code}"
    lines, text = [], []
    try:
        raw = resp.content
    finally:
        resp.close()
    try:
        plain = _unseal(raw.decode(), pin, at)
    except Exception:
        plain = raw.decode("utf-8", "replace")
    for event, data in _parse_sse(plain):
        try:
            obj = json.loads(data) if data else {}
        except ValueError:
            obj = {}
        piece = obj.get("text") or obj.get("content") or obj.get("response") or ""
        if event in ("output", "message", "delta") and isinstance(piece, str) and piece:
            text.append(piece)
            lines.append(_chunk(model, {"content": piece}))
        elif event == "error":
            return None, str(obj.get("code") or "v5")
        elif event == "done":
            lines.append(_chunk(model, {}, "stop"))
            lines.append("data: [DONE]")
            return lines, None
    if text:
        lines += [_chunk(model, {}, "stop"), "data: [DONE]"]
        return lines, None
    return None, "empty"


def _v3_once(payload: dict, token: str, uid: str) -> tuple[list[str] | None, str | None]:
    model = payload["model"]
    prompt = _v5_prompt(payload)[:100000]
    task = {"model_name": model, "agent_type": "solo_agent_remote", "prompt": prompt,
            "user_input": prompt, "available_tool_list": []}
    sealed, pin, at = _seal(json.dumps(task, ensure_ascii=False))
    trace, span = secrets.token_hex(16), secrets.token_hex(8)
    headers = _agent_headers(token, uid)
    headers.update({"X-Request-Pin": pin, "X-Requested-At": at, "X-Helios": f"1:{trace}:{span}",
                    "X-Medusa": "m" + trace[:16], "X-Ide-Version-Code": V3_CODE})
    try:
        resp = requests.post(V3_HOST + "/api/agent/v3/create_agent_task", data=sealed.encode(),
                             headers=headers, timeout=STREAM_TIMEOUT)
    except requests.RequestException as exc:
        raise UpstreamError(502, "upstream_transport_error", "TRAE agent-v3 连接中断。") from exc
    if not resp.ok:
        resp.close()
        return None, f"http:{resp.status_code}"
    try:
        plain = _unseal(resp.text, resp.headers.get("X-Request-Pin", pin), resp.headers.get("X-Requested-At", at))
    except Exception:
        plain = resp.text
    finally:
        resp.close()
    text = plain.strip()
    try:
        obj = json.loads(text)
        text = obj.get("content") or obj.get("response") or obj.get("text") or text
    except ValueError:
        pass
    if not str(text).strip():
        return None, "empty"
    return [_chunk(model, {"role": "assistant", "content": str(text)}), _chunk(model, {}, "stop"), "data: [DONE]"], None


def chat(payload: dict, token: str, uid: str) -> _Response:
    body = _prepare(payload, MAIN_FUNCTION)
    functions = [body.get("function") or MAIN_FUNCTION]
    if AGENT_FUNCTION not in functions:
        functions.append(AGENT_FUNCTION)
    last = "empty"
    for function in functions:
        lines, err = _solo_once(body, token, uid, function)
        if lines:
            return _Response(lines)
        last = err or last
        if err not in ("4001", "4023", "empty"):
            break
    for attempt in (_v5_once, _v3_once):
        lines, err = attempt(body, token, uid)
        if lines:
            return _Response(lines)
        last = err or last
        if err and err.startswith("http:401"):
            raise UpstreamError(401, "upstream_auth_expired", "TRAE 登录已失效，请重新授权。")
    if last == "rate":
        raise UpstreamError(429, "upstream_rate_limit", "TRAE 当前账号被限流。", retry_after=60)
    if last == "4008":
        raise UpstreamError(429, "upstream_quota", "TRAE 当前账号额度已用完。", retry_after=1800)
    if last == "1005":
        raise UpstreamError(400, "model_not_available", "当前账号套餐不支持该模型。")
    raise UpstreamError(502, "upstream_error", f"TRAE 未返回有效内容（{last}）。")


def _chat_model(item: dict) -> bool:
    if item.get("config_source") != 1 or item.get("is_invisible_to_user"):
        return False
    display = item.get("display_config") or {}
    if display.get("is_custom_model") or not display:
        return False
    name = str(item.get("config_name") or "").lower()
    blocked = ("agent", "summary", "sagitta", "aquila", "file_search", "explore_", "computer_use", "browser_use", "custom_model")
    return bool(name) and not any(word in name for word in blocked)


def _detail(token: str, uid: str, function: str) -> list[dict]:
    body = {"function": function, "config_names": None, "need_prompt": False,
            "current_config_info": None, "poly_prompt": True, "mode_type": None, "agent_type": None}
    resp = requests.post(HOST + "/api/ide/v1/get_detail_param", json=body,
                         headers=_headers(token, uid, False), timeout=TIMEOUT)
    if resp.status_code in (401, 403):
        raise UpstreamError(401, "upstream_auth_expired", "TRAE 登录已失效，请重新授权。")
    if not resp.ok:
        return []
    rows = []
    for item in resp.json().get("config_info_list") or []:
        if isinstance(item, dict) and _chat_model(item):
            rows.append(item)
    return rows


def _declared_efforts(item: dict) -> list[str]:
    # Only use an explicit list. A default or a display label isn't a ladder.
    reasoning = item.get("reasoning")
    for source in (item, reasoning):
        if isinstance(source, dict):
            for key in ("supported_efforts", "supportedEfforts"):
                values = source.get(key)
                if isinstance(values, list):
                    levels = [v for v in values if isinstance(v, str) and v]
                    if levels:
                        return levels
    return []


def _catalog(token: str, uid: str) -> list[tuple[str, str, list[str]]]:
    resp = requests.get(HOST + "/api/remote/v1/models", params={"functions": f"{AGENT_FUNCTION},{MAIN_FUNCTION}"},
                        headers=_headers(token, uid, False), timeout=TIMEOUT)
    if not resp.ok:
        return []
    out = []
    for group in ((resp.json().get("data") or {}).get("list") or []):
        if group.get("function") != AGENT_FUNCTION:
            continue
        for model in group.get("models") or []:
            name = str(model.get("name") or "").strip()
            if name:
                out.append((name, str(model.get("display_name") or name), _declared_efforts(model)))
    return out


def models(token: str, uid: str) -> list[dict]:
    now = time.time()
    cached = _MODELS.get(uid)
    if cached and now - cached[0] < 300:
        return cached[1]
    details = {item.get("config_name"): item for item in _detail(token, uid, MAIN_FUNCTION)}
    details.update({item.get("config_name"): item for item in _detail(token, uid, AGENT_FUNCTION) if item.get("config_name") not in details})
    catalog = _catalog(token, uid)
    order = catalog or [(key, "", []) for key in details]
    rows = []
    for model_id, label, efforts in order:
        item = details.get(model_id) or {}
        display = item.get("display_config") or {}
        row = {"id": model_id, "name": str(label or display.get("display_name") or model_id)[:80]}
        levels = efforts or _declared_efforts(item)
        if levels:
            row["supported_efforts"] = levels
        rows.append(row)
    _MODELS[uid] = (now, rows)
    return rows


def credits(token: str, uid: str) -> dict:
    resp = requests.post(UG + "/trae/api/v2/pay/ide_user_ent_usage", json={}, timeout=TIMEOUT, headers={
        "Authorization": f"Cloud-IDE-JWT {token}", "Content-Type": "application/json",
        "User-Agent": "VSCode 1.107.1 (TRAE SOLO CN)", "X-Device-Id": device_id(uid),
        "X-Market-User-Id": market_user_id(uid), "Vscode-Sessionid": session_id(uid),
        "X-User-Region": "CN"})
    if resp.status_code in (401, 403):
        raise UpstreamError(401, "upstream_auth_expired", "TRAE 登录已失效，请重新授权。")
    if not resp.ok:
        raise UpstreamError(502, "upstream_error", f"TRAE 积分暂不可用（HTTP {resp.status_code}）。")
    return _usage_report(resp.json(), int(time.time() * 1000))


def _usage_report(root, now):
    # Same CN entitlement scope and quota fallback as TraeUpstream.fetchUsageDetail.
    from .credit_book import number

    def amount(obj, key):
        raw = obj.get(key) if isinstance(obj, dict) else None
        try:
            value = float(raw) if isinstance(raw, str) else raw
            return value if number(value) else None
        except (ValueError, OverflowError):
            return None

    summary = root.get('usage_summary') or {}
    total = amount(summary, 'total_amount')
    spent = amount(summary, 'consumed_amount')
    if total is None or ('consumed_amount' in summary and spent is None):
        raise UpstreamError(502, 'upstream_error', 'TRAE 积分明细暂不可用。')
    packages, counters = [], {}
    for pack in root.get('user_entitlement_pack_list') or []:
        if not isinstance(pack, dict):
            continue
        base = pack.get('entitlement_base_info') or {}
        if not isinstance(base, dict) or base.get('available_endpoint', 0) not in (0, '0'):
            continue
        extra = base.get('product_extra') or {}
        extra = extra.get('package_extra') if isinstance(extra, dict) else None
        size = amount(extra.get('quota'), 'credits_limit') if isinstance(extra, dict) else None
        size = size or amount(base.get('quota'), 'credits_limit')
        end = int(amount(base, 'end_time') or 0)
        if end < 10**12:
            end *= 1000
        if not size or end <= now or end >= 253402300800000:
            continue
        usage = pack.get('usage') or {}
        used = amount(usage, 'credits_amount')
        if used is None and 'credits_amount' in usage:
            continue
        used = used or 0
        counters[str(end)] = counters.get(str(end), 0) + used
        if size > used:
            packages.append(dict(expires_at=end, remain=round(size-used, 6), size=size))
    return dict(total=int(max(0, total - (spent or 0))), packages=packages,
                counters=counters, consumed=spent)


def exchange(refresh: str) -> dict:
    resp = requests.post(OAUTH + "/cloudide/api/v3/trae/oauth/ExchangeToken", timeout=TIMEOUT,
                         json={"ClientID": CLIENT_ID, "RefreshToken": refresh, "ClientSecret": "-", "UserID": ""},
                         headers={"Content-Type": "application/json", "User-Agent": f"Trae/{IDE_VERSION}"})
    if resp.status_code in (400, 401, 403):
        raise UpstreamError(401, "upstream_auth_expired", "TRAE 登录已失效，请重新授权。")
    if not resp.ok:
        raise UpstreamError(502, "upstream_error", f"TRAE 续期失败（HTTP {resp.status_code}）。")
    result = (resp.json() or {}).get("Result") or {}
    token = result.get("Token") or ""
    if not token:
        raise UpstreamError(401, "upstream_auth_expired", "TRAE 续期没有返回新凭据。")
    expires = result.get("TokenExpireAt") or 0
    try:
        expires = int(expires)
    except (TypeError, ValueError):
        expires = 0
    if 0 < expires < 10**12:
        expires *= 1000
    if not expires:
        duration = int(result.get("TokenExpireDuration") or 0)
        expires = int((time.time() + duration) * 1000) if duration else 0
    return {"accessToken": token, "refreshToken": result.get("RefreshToken") or refresh,
            "expiresAt": expires or int((time.time() + 14 * 86400) * 1000)}


_android_chat = None


def bind_android(port: int, proof: str) -> None:
    """The Android launcher binds once per guest, before accepting HTTP traffic."""
    from functools import partial
    from .trae_native import native_chat
    global _android_chat
    if _android_chat is not None or not 0 < port < 65536 or not re.fullmatch(r'[0-9a-f]{64}', proof):
        raise RuntimeError('android bridge')
    _android_chat = partial(native_chat, port, proof)


class TraeClient:
    def __init__(self, doc: Document):
        self.doc = doc

    def models(self) -> list[dict]:
        return models(self.doc.token, self.doc.uid)

    def chat(self, payload: dict, **_kw):
        transport = _android_chat if _android_chat is not None else chat
        return transport(payload, self.doc.token, self.doc.uid)

    def credits(self) -> dict:
        return credits(self.doc.token, self.doc.uid)

    def refresh(self) -> dict:
        if not self.doc.refresh_token:
            raise UpstreamError(401, "credential_required", "TRAE 缺少可续期凭据，请重新授权。")
        # 官方实现只在到期前 7 天续，避免无谓轮换 refresh token。
        exp = self.doc.token_expires_at
        if exp and exp > (time.time() + RENEW_AHEAD) * 1000 and self.doc.token:
            return {"accessToken": self.doc.token, "refreshToken": self.doc.refresh_token, "expiresAt": exp}
        return exchange(self.doc.refresh_token)
