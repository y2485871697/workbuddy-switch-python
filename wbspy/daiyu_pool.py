"""Exact-model scheduling for the Daiyu guest. Standalone wbspy keeps lane routing."""
from collections import Counter
from itertools import chain
import json
import math
import threading
import time

from .pool import AccountPool, _key, _lane_of
from .upstream import UpstreamError


# Matches TraeBridge.slots; this is a guest limit, not an account failure.
TRAE_SLOTS = 8


# Only the guest reconciles efforts. An omitted effort means provider default,
# not "off". Never infer ability from a model name or the catalog's list order.
_EFFORTS = ('none', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max')


def _route_payload(payload, row):
    supported = row.get('supported_efforts')
    if not isinstance(supported, list) or not supported:
        return payload
    requested = payload.get('reasoning_effort')
    reasoning, thinking = payload.get('reasoning'), payload.get('thinking')
    if requested is None and isinstance(reasoning, dict):
        requested = reasoning.get('effort')
    if requested is None and (payload.get('enable_thinking') is False or payload.get('thinking_mode') is False
                              or thinking is False or isinstance(thinking, dict) and thinking.get('type') == 'disabled'):
        requested = 'none'
    if not isinstance(requested, str) or not requested:
        return payload
    chosen = requested if requested in supported else None
    if chosen is None and requested in ('off', 'none'):
        chosen = next((e for e in ('none', 'off') if e in supported), None)
    level = 'none' if requested == 'off' else requested
    if chosen is None and level in _EFFORTS:
        chosen = next((e for e in _EFFORTS[_EFFORTS.index(level) + 1:] if e in supported), None)
    if chosen is None:
        raise UpstreamError(400, 'effort_unsupported', '该模型没有支持所选思考档位或更高档位的可用账号。')
    if chosen == payload.get('reasoning_effort'):
        return payload
    body = {**payload, 'reasoning_effort': chosen}
    if isinstance(reasoning, dict) and 'effort' in reasoning:
        body['reasoning'] = {**reasoning, 'effort': chosen}
    if chosen not in ('none', 'off'):
        # Some clients encode disabled twice. Don't send low + disabled together.
        for key in ('enable_thinking', 'thinking_mode', 'thinking'):
            if body.get(key) is False:
                body[key] = True
        if isinstance(thinking, dict) and thinking.get('type') == 'disabled':
            body['thinking'] = {**thinking, 'type': 'enabled'}
    return body


def _first_error(error):
    code = str(error.get('code') or error.get('type') or '')
    if code in ('insufficient_quota', 'upstream_quota'):
        return UpstreamError(429, 'upstream_quota', '账号额度不足。')
    if code in ('429', 'rate_limit_error', 'rate_limit_exceeded', 'upstream_rate_limit', 'local_queue_timeout'):
        delay = error.get('retry_after')
        return UpstreamError(429, 'upstream_rate_limit', '账号繁忙。',
                             retry_after=min(delay, 3600) if type(delay) is int and delay > 0 else 2)
    if code in ('401', 'upstream_auth_expired', 'credential_required'):
        return UpstreamError(401, 'upstream_auth_expired', '账号需要重新授权。')
    if code in ('500', '502', '503', '504', 'server_error', 'upstream_error'):
        return UpstreamError(502, 'upstream_error', '上游未能开始响应。')
    return UpstreamError(400, 'upstream_rejected', '上游拒绝了请求。')


class Admission:
    """Single reader. Buffer only the prelude, never restart a committed stream."""
    def __init__(self, response, release):
        self.response = response
        self.release = release
        self.lock = threading.Lock()

    def open(self):
        # These adapters normally present stream errors as assistant prose.
        from .qoder_stream import _EncryptedShapeResponse
        from .zcode import _OpenAIShapeResponse
        if isinstance(self.response, (_EncryptedShapeResponse, _OpenAIShapeResponse)):
            self.response.structured_errors = True
        lines = iter(self.response.iter_lines(decode_unicode=False))
        prefix = []
        size = 0
        for raw in lines:
            line = raw if isinstance(raw, bytes) else raw.encode()
            size += len(line)
            prefix.append(line)
            if len(prefix) >= 64 or size > 65536:
                break  # bounded lookahead: commit rather than risk replay
            if not line.strip() or line.startswith((b':', b'event:')):
                continue
            if not line.startswith(b'data:'):
                break
            try:
                chunk = json.loads(line[5:])
            except ValueError:
                break
            if not isinstance(chunk, dict):
                break
            if isinstance(chunk.get('error'), dict) and not chunk.get('choices'):
                raise _first_error(chunk['error'])
            # Only unambiguous role-only chunks can precede a retry. Reasoning,
            # a tool fragment, finish, usage or an unknown shape commits the route.
            choices = chunk.get('choices')
            if chunk.get('usage') or not isinstance(choices, list) or any(
                not isinstance(c, dict) or c.get('finish_reason') or 'message' in c
                or not isinstance(c.get('delta'), dict) or set(c['delta']) - {'role', 'content'}
                or c['delta'].get('content') not in (None, '') for c in choices
            ):
                break
        else:
            raise UpstreamError(502, 'upstream_transport_error', '上游未返回响应。')
        self.lines = chain(prefix, lines)
        return self

    def iter_lines(self, decode_unicode=False):
        for line in self.lines:
            if decode_unicode and isinstance(line, bytes):
                yield line.decode('utf-8')
            else:
                yield line

    def close(self):
        with self.lock:
            release, self.release = self.release, None
        if release:
            try:
                self.response.close()
            finally:
                release()


class DaiyuPool(AccountPool):
    def __init__(self, documents):
        super().__init__(documents)
        self._lock = threading.RLock()  # pick's round-robin cursor shares admission lock
        self._catalog_lock = threading.Lock()
        self.inflight = Counter()
        self._failures = {}  # cooldown reason only, never retain exception tracebacks

    def _models_by_account_raw(self, ttl=300):
        with self._catalog_lock:
            return super()._models_by_account_raw(ttl)

    def _routes(self, model, lane, payload, guard):
        # Keep each candidate's effective body local to this request. Check and
        # send the same effort even if a concurrent refresh replaces the catalog.
        routes = {}
        rejected = None
        for doc, rows in self._models_by_account_raw():
            if not self._is_usable(doc, '*'):
                continue
            rid = self._route_id(doc, model)
            if rid in getattr(self, 'closed', {}).get(doc.channel_id, ()):
                continue
            row = next((r for r in rows if r['id'] == rid), None)
            if row is None:
                # No catalog evidence: preserve direct routing only for the requested lane.
                if not rows and _lane_of(doc) == lane:
                    routes[_key(doc)] = payload
                continue
            try:
                body = _route_payload(payload, row)
                guard([row], rid, body)
            except UpstreamError as exc:
                rejected = exc
                continue
            routes[_key(doc)] = body
        if not routes and rejected:
            raise rejected
        return routes

    def _channel_ties(self, candidates):
        loads = Counter()
        for key, n in self.inflight.items():
            if key in self.documents:
                loads[self.documents[key].channel_id] += n
        low = min(loads[d.channel_id] for d in candidates)
        return [d for d in candidates if loads[d.channel_id] == low]

    def _reserve(self, routes, model, tried, session, last):
        # Selection and increment are indivisible, but no upstream I/O holds this lock.
        with self._lock:
            now = time.time()
            loads = Counter()
            for key, n in self.inflight.items():
                if key in self.documents:
                    loads[self.documents[key].channel_id] += n
            candidates, waits, other = [], [], last
            for k in routes:
                doc = self.documents.get(k)
                if not doc or not self._is_usable(doc, model, now=now, lane=None):
                    if not doc or not self._is_usable(doc, '*', now=now, lane=None):
                        continue
                    if self._route_id(doc, model) in getattr(self, 'closed', {}).get(doc.channel_id, ()):
                        continue
                    delay = self.cooldowns.get(k, model) - now
                    if delay > 0:
                        reason = self._failures.get((k, model))
                        if reason and reason[1] == 'upstream_rate_limit':
                            waits.append(delay)
                        elif reason and other is None:
                            other = UpstreamError(*reason, '其余账号仍在冷却中。')
                    continue
                if doc.channel_id == 'trae' and loads['trae'] >= TRAE_SLOTS:
                    waits.append(1)
                elif k not in tried:
                    candidates.append(doc)
            if not candidates:
                if other:
                    raise other
                if waits:
                    raise UpstreamError(429, 'daiyu_pool_busy', '该模型的可用账号均繁忙。',
                                        retry_after=max(1, math.ceil(min(waits))))
                raise UpstreamError(503, 'no_available_accounts', '此模型没有可用账号。')
            ready = [d for d in candidates if not self._credits_exhausted(d)] or candidates
            # Never stack a parallel shard on a busy account just because its
            # credits expire sooner. At equal load, use the shared credit policy.
            low = min(self.inflight[_key(d)] for d in ready)
            idle = [d for d in ready if self.inflight[_key(d)] == low]
            allowed = {_key(d) for d in idle}
            doc = self.pick(model, exclude=self.documents.keys() - allowed, session=session, lane=None)
            if doc is None:
                raise UpstreamError(503, 'no_available_accounts', '账号状态已变化。')
            self.inflight[_key(doc)] += 1
            return doc

    def _release(self, k):
        with self._lock:
            self.inflight[k] -= 1
            if not self.inflight[k]:
                del self.inflight[k]

    def chat_failover(self, payload, session=None, lane='workbuddy', inject=None, *,
                      guard=lambda *_: None, disconnected=lambda: False):
        model = payload['model']
        routes = self._routes(model, lane, payload, guard)
        if not routes:
            # Expired credentials are absent from healthy() and therefore from
            # the catalog. Retain the old requested-lane recovery path only.
            for doc in list(self.documents.values()):
                if (_lane_of(doc) == lane and 'chat' in doc.capabilities and not doc.api_ready
                        and doc.channel_id not in self.disabled_channels() and not disconnected()
                        and self._revive(doc)):
                    self.invalidate_model_cache()
                    routes = self._routes(model, lane, payload, guard)
                    if routes:
                        break
        tried, renewed = set(), set()
        last = None
        while True:
            if disconnected():
                raise UpstreamError(499, 'client_closed', '客户端已断开。')
            doc = self._reserve(routes, model, tried, session, last)
            k = _key(doc)
            tried.add(k)
            admission = None
            try:
                body = dict(routes[k])
                response = self._chat_safe(doc, inject(doc, body) if inject else body)
                admission = Admission(response, lambda key=k: self._release(key))
                try:
                    return doc, admission.open()
                except UpstreamError:
                    raise
                except Exception as exc:
                    raise UpstreamError(502, 'upstream_transport_error', '上游首帧中断。') from exc
            except BaseException as exc:
                try:
                    if not isinstance(exc, UpstreamError):
                        raise
                    if not (self._should_failover(exc) or exc.kind == 'model' or
                            (exc.code == 'upstream_error' and exc.status >= 500)):
                        raise
                    with self._lock:
                        self.apply_error(doc, exc, model)
                        self._unbind(session, k)
                        self._failures[k, model] = (exc.status, exc.code)
                        self._failures = {p: v for p, v in self._failures.items()
                                          if self.cooldowns.get(*p) > time.time()}
                    if exc.kind != 'rate':
                        last = exc
                finally:
                    if admission is None:
                        self._release(k)
                    else:
                        admission.close()
                if exc.kind == 'auth' and k not in renewed and not disconnected():
                    renewed.add(k)
                    if self._revive(doc):
                        tried.discard(k)
                        last = None
