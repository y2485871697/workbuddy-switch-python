"""No credentials or network; real routing, admission, streaming and HTTP handling."""
import asyncio
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import patch
from threading import Barrier
import httpx
import pytest

from wbspy.daiyu_pool import DaiyuPool, TRAE_SLOTS
from wbspy.gateway import create_app
from wbspy.pool import _key
from wbspy.upstream import UpstreamError


OK = b'data: {"model":"m","choices":[{"delta":{"content":"ok"}}]}'
TOOL = b'data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"t","function":{"name":"f","arguments":"{}"}}]}}]}'
RATE = b'data: {"error":{"code":"rate_limit_exceeded","retry_after":5}}'
ROLE = b'data: {"choices":[{"delta":{"role":"assistant"}}]}'


class Response:
    def __init__(self, *lines):
        self.lines = lines or (OK,)
        self.closed = 0

    def iter_lines(self, **kw):
        yield from self.lines
        yield b'data: [DONE]'

    def close(self):
        self.closed += 1


class Pool(DaiyuPool):
    def __init__(self, *channels):
        super().__init__([])
        self.calls = []
        self.disabled = set()
        self.strategy = 'priority'
        for i, cid in enumerate(channels):
            uid = str(sum(c == cid for c in channels[:i]))
            doc = SimpleNamespace(storage_scope=cid, uid=uid, channel_id=cid, region='cn',
                                  capabilities={'chat'}, api_ready=True)
            self.documents[_key(doc)] = doc
            self.clients[_key(doc)] = SimpleNamespace(models=lambda: [{'id': 'm'}], chat=lambda _: Response())

    def _distribution(self): return self.strategy
    def disabled_channels(self): return self.disabled
    def _credits_cache(self): return {}
    def _priority_threshold(self): return 0
    def _order_map(self): return {}
    def remember_credits(self, *args): pass

    def _chat_safe(self, doc, body):
        self.calls.append(_key(doc))
        return super()._chat_safe(doc, body)

    def send(self, **kwargs):
        return self.chat_failover({'model': 'm'}, session='same', lane='trae', **kwargs)


def fail(code, status=429, wait=3):
    def chat(_):
        raise UpstreamError(status, code, 'fixture', retry_after=wait)
    return chat


@pytest.mark.parametrize('strategy', ['balanced', 'priority', 'round-robin'])
def test_atomic_inflight_beats_affinity(strategy):
    pool = Pool('trae', 'trae', 'buddy', 'cline')
    pool.strategy = strategy
    gate = Barrier(4)
    def chat(_):
        gate.wait(timeout=5)
        return Response()
    for client in pool.clients.values():
        client.chat = chat
    with ThreadPoolExecutor(4) as workers:
        answers = list(workers.map(lambda _: pool.send(), range(4)))
    assert len(set(pool.calls)) == 4
    assert pool.inflight == Counter(pool.calls)
    for _, resp in answers:
        resp.close()
        resp.close()
        assert resp.response.closed == 1
    assert not pool.inflight


def test_only_exact_supported_enabled_rows():
    pool = Pool('trae', 'buddy', 'cline', 'qoder', 'zcode')
    pool.clients['trae', '0'].models = lambda: [{'id': 'm-fast', 'name': 'm'}]
    pool.clients['cline', '0'].models = lambda: []
    pool.disabled.add('qoder')
    pool.clients['buddy', '0'].models = lambda: [{'id': 'M'}]
    doc, resp = pool.send()
    assert doc.channel_id == 'zcode'
    resp.close()


def test_first_frame_rate_and_transport_move_to_new_channel():
    pool = Pool('trae', 'buddy', 'cline')
    first = Response(ROLE, RATE)
    pool.clients['trae', '0'].chat = lambda _: first
    pool.clients['buddy', '0'].chat = fail('upstream_transport_error', 502)
    doc, resp = pool.send()
    assert doc.channel_id == 'cline' and first.closed == 1
    assert list(resp.iter_lines()) == [OK, b'data: [DONE]']
    assert len(pool.calls) == 3
    resp.close()
    assert not pool.inflight


@pytest.mark.parametrize('chunk', [OK, TOOL, b'data: {"choices":[{"delta":{"reasoning_content":"r"}}]}'])
def test_no_replay_after_output(chunk):
    pool = Pool('trae', 'buddy')
    pool.clients['trae', '0'].chat = lambda _: Response(chunk, RATE)
    doc, resp = pool.send()
    assert list(resp.iter_lines())[:2] == [chunk, RATE]
    resp.close()
    assert len(pool.calls) == 1 and not pool.inflight


def test_mixed_failures_are_not_pool_busy():
    pool = Pool('trae', 'buddy')
    pool.clients['trae', '0'].chat = fail('upstream_quota')
    pool.clients['buddy', '0'].chat = fail('upstream_rate_limit')
    for _ in range(2):
        with pytest.raises(UpstreamError) as caught:
            pool.send()
        assert caught.value.code == 'upstream_quota'
    assert len(pool.calls) == 2 and not pool.inflight


def test_invalid_request_and_disconnected_client_do_not_move():
    pool = Pool('trae', 'buddy')
    pool.clients['trae', '0'].chat = fail('invalid_request', 400)
    with pytest.raises(UpstreamError) as caught:
        pool.send()
    assert caught.value.status == 400 and not pool.inflight
    pool.clients['trae', '0'].chat = fail('upstream_rate_limit')
    with pytest.raises(UpstreamError) as caught:
        pool.send(disconnected=lambda: len(pool.calls) == 2)
    assert caught.value.status == 499 and not pool.inflight and len(pool.calls) == 2


def test_bridge_limit_uses_other_channel_then_releases():
    pool = Pool('trae', 'buddy')
    pool.disabled.add('buddy')
    answers = [pool.send() for _ in range(TRAE_SLOTS)]
    with pytest.raises(UpstreamError) as caught:
        pool.send()
    assert caught.value.code == 'daiyu_pool_busy'
    pool.disabled.clear()
    pool.invalidate_model_cache()
    doc, resp = pool.send()
    assert doc.channel_id == 'buddy'
    resp.close()
    for _, resp in answers:
        resp.close()
    assert not pool.inflight


def test_http_all_busy_and_recovery(monkeypatch, tmp_path):
    monkeypatch.setenv('WBSPY_FTP_PORT', '0')
    monkeypatch.setenv('HOME', str(tmp_path))
    pool = Pool('trae', 'buddy')
    for i, client in enumerate(pool.clients.values()):
        client.chat = fail('upstream_rate_limit', wait=6-i*3)
    async def check():
        with patch('wbspy.gateway.LEDGER.record') as record, patch('wbspy.gateway.load_config', return_value={}):
            app = create_app(pool, api_key='test')
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test',
                                         headers={'Authorization': 'Bearer test'}) as client:
                def post(stream=True):
                    return client.post('/v1/chat/completions', json={'model': 'trae:m', 'stream': stream,
                        'messages': [{'role': 'user', 'content': 'hi'}]})
                for _ in range(2):
                    r = await post()
                    assert r.status_code == 429, r.text
                    assert r.json()['error']['code'] == 'daiyu_pool_busy'
                    assert 1 <= int(r.headers['retry-after']) <= 3
                assert len(pool.calls) == 2
                pool.cooldowns.set(('buddy', '0'), 'm', 0)
                pool.clients['buddy', '0'].chat = lambda _: Response(OK)
                r = await post()
                assert r.status_code == 200 and '"model":"trae:m"' in r.text and 'ok' in r.text
                assert record.call_args.kwargs['provider'] == 'workbuddy' and not pool.inflight
                pool.clients['buddy', '0'].chat = lambda _: Response(TOOL)
                r = await post(False)
                assert r.json()['choices'][0]['message']['tool_calls'][0]['id'] == 't'
                assert not pool.inflight
    asyncio.run(check())


@pytest.mark.parametrize('strategy', ['priority', 'round-robin', 'balanced'])
def test_expiry_across_channels_same_uid_and_no_data(strategy, tmp_path):
    from wbspy import store
    from wbspy.credit_book import CreditBook
    now = 1800000000000
    pool = Pool('trae', 'buddy', 'zcode', 'cline')
    pool.strategy = strategy
    a, b, c, unknown = pool.documents.values()
    with patch.object(store, 'ROOT', tmp_path), patch('time.time', return_value=now / 1000):
        pool.credit_book = book = CreditBook()
        assert len({pool.credit_key(d) for d in pool.documents.values()}) == 4
        def expires(doc, hours):
            book.record(doc, {'total': 200, 'packages': [{'expires_at': now + 3600000 * hours, 'remain': 200}]})
        expires(a, 30)
        expires(b, 12)
        expires(c, 20)
        first, r1 = pool.send()
        assert first is b
        second, r2 = pool.send()
        assert second is c
        r1.close()
        r2.close()
        book.configure('minimum', '201')
        assert book.pick([a,b,c,unknown], now, 0, 0) is None
        book.configure('minimum', '100')
        assert book.pick([a,b,c,unknown], now, 0, 0) is b
        expires(c, 3)
        assert book.pick([a,b,c], now + 60000, 0, 0) is b
        assert book.pick([a,b,c], now + 960000, 0, 0) is c
        assert book.pick([a,b,c], now + 7200001, 0, 0) is None


def test_effort_parallel_prefixed_http_and_failover(monkeypatch, tmp_path):
    from wbspy.upstream import normalize_payload, parse_reasoning
    monkeypatch.setenv('WBSPY_FTP_PORT', '0')
    monkeypatch.setenv('HOME', str(tmp_path))
    pool = Pool('buddy', 'trae')
    mid = 'deepseek-v4.1'
    wb, trae = pool.clients.values()
    wb.models = lambda: [{'id': mid, **parse_reasoning({'supportedEfforts': ['high', 'low', 'medium']})}]
    trae.models = lambda: [{'id': mid, 'supported_efforts': ['none', 'minimal', 'low', 'medium', 'high']}]
    seen = []
    gate = Barrier(2)
    def chat(channel, body):
        wire = normalize_payload(body) if channel == 'wb' else body
        seen.append((channel, wire['model'], wire['reasoning_effort']))
        if gate is not None:
            gate.wait(timeout=5)
        return Response(RATE if channel == 'wb' and gate is None else OK)
    wb.chat = lambda body: chat('wb', body)
    trae.chat = lambda body: chat('trae', body)
    async def check():
        nonlocal gate
        with patch('wbspy.gateway.LEDGER.record'), patch('wbspy.gateway.load_config', return_value={}):
            app = create_app(pool, api_key='test')
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test',
                                         headers={'Authorization': 'Bearer test'}) as client:
                async def post(prefix, effort):
                    r = await client.post('/v1/chat/completions', json={'model': prefix + ':' + mid,
                        'reasoning_effort': effort, 'messages': [{'role': 'user', 'content': 'hi'}]})
                    assert r.status_code == 200, r.text
                    assert r.json()['model'] == prefix + ':' + mid
                await asyncio.gather(post('trae', 'none'), post('trae', 'none'))
                assert sorted(seen) == [('trae', mid, 'none'), ('wb', mid, 'low')]
                gate = None
                seen.clear()
                pool.session_map.clear()
                await post('workbuddy', 'minimal')
                assert seen == [('wb', mid, 'low'), ('trae', mid, 'minimal')]
                assert not pool.inflight
    asyncio.run(check())


@pytest.mark.parametrize('request_fields,expected', [
    ({'reasoning_effort': 'off'}, 'low'), ({'reasoning_effort': 'medium'}, 'high'),
    ({'reasoning_effort': 'high'}, 'high'), ({'reasoning': {'effort': 'none'}}, 'low'),
    ({'thinking': {'type': 'disabled'}, 'enable_thinking': False}, 'low'), ({}, None),
])
def test_effort_nearest_up_without_mutation(request_fields, expected):
    import copy
    from wbspy.gateway import capability_guard
    pool = Pool('buddy')
    wb = pool.clients['buddy', '0']
    wb.models = lambda: [{'id': 'm', 'supported_efforts': ['high', 'low']}]
    seen = []
    wb.chat = lambda body: seen.append(body) or Response()
    raw = {'model': 'm', **request_fields}
    original = copy.deepcopy(raw)
    _, response = pool.chat_failover(raw, guard=capability_guard)
    response.close()
    assert raw == original and len(seen) == 1
    assert seen[0].get('reasoning_effort') == expected
    if 'thinking' in raw:
        assert seen[0]['thinking']['type'] == 'enabled' and seen[0]['enable_thinking'] is True
    if 'reasoning' in raw:
        assert seen[0]['reasoning']['effort'] == expected


def test_effort_never_downgrades_or_bypasses_vision_guard():
    from wbspy.gateway import capability_guard
    pool = Pool('buddy', 'trae')
    wb, trae = pool.clients.values()
    wb.models = lambda: [{'id': 'm', 'supported_efforts': ['low', 'high'], 'supports_images': False}]
    trae.models = lambda: [{'id': 'm', 'supported_efforts': ['max']}]
    doc, response = pool.chat_failover({'model': 'm', 'reasoning_effort': 'xhigh'}, guard=capability_guard)
    response.close()
    assert doc.channel_id == 'trae'
    pool.disabled.add('trae')
    for effort in ('xhigh', 'unknown'):
        with pytest.raises(UpstreamError) as caught:
            pool.chat_failover({'model': 'm', 'reasoning_effort': effort}, guard=capability_guard)
        assert caught.value.code == 'effort_unsupported' and caught.value.status == 400
    with pytest.raises(UpstreamError) as caught:
        pool.chat_failover({'model': 'm', 'reasoning_effort': 'none',
                            'messages': [{'content': [{'type': 'image_url'}]}]}, guard=capability_guard)
    assert caught.value.code == 'model_vision_unsupported' and len(pool.calls) == 1


def test_trae_declared_effort_metadata_and_unknown_passthrough():
    from wbspy import trae_client as tc
    from wbspy.gateway import capability_guard
    catalog = {'data': {'list': [{'function': tc.AGENT_FUNCTION, 'models': [
        {'name': 'a', 'supported_efforts': ['none', 'high']}, {'name': 'b'}, {'name': 'm'}]}]}}
    details = [{'config_name': 'b', 'reasoning': {'supportedEfforts': ['minimal', 'low']}},
               {'config_name': 'm', 'reasoning': {'effort': 'high'}}]
    with patch.object(tc, '_MODELS', {}), patch.object(tc, '_detail', return_value=details), \
            patch.object(tc.requests, 'get', return_value=SimpleNamespace(ok=True, json=lambda: catalog)):
        rows = tc.models('test', 'example')
    assert [r.get('supported_efforts') for r in rows] == [['none', 'high'], ['minimal', 'low'], None]
    pool = Pool('trae')
    trae = pool.clients['trae', '0']
    trae.models = lambda: rows
    seen = []
    trae.chat = lambda body: seen.append(body) or Response()
    _, response = pool.chat_failover({'model': 'm', 'reasoning_effort': 'none'}, guard=capability_guard)
    response.close()
    assert seen == [{'model': 'm', 'reasoning_effort': 'none'}]
