"""Per-guest bridge to Daiyu's pinned TraeWork2API Android transport.

No endpoint, proof or identity is taken from client payloads. Authenticate the
Android peer before writing the request; never persist or log request data.
"""
import hmac
import json
import secrets
import socket
import struct
import time

from .upstream import UpstreamError


class NativeResponse:
    status_code = 200
    ok = True
    headers = {'content-type': 'text/event-stream'}

    def __init__(self, sock, reader):
        self.sock, self.reader = sock, reader
        self.first = self._read()

    def _read(self):
        while True:
            line = self.reader.readline(16 * 1024 * 1024 + 1)
            if not line.endswith(b'\n') or len(line) > 16 * 1024 * 1024:
                raise UpstreamError(502, 'upstream_transport_error', 'TRAE 响应中断。')
            if line.startswith(b'error:'):
                code = line[6:].strip()
                if code == b'rate':
                    raise UpstreamError(429, 'upstream_rate_limit', 'TRAE 账号繁忙。', retry_after=2)
                if code == b'rejected':
                    raise UpstreamError(400, 'upstream_rejected', 'TRAE 拒绝了请求。')
                if code == b'quota':
                    raise UpstreamError(429, 'upstream_quota', 'TRAE 额度不足。', retry_after=1800)
                if code == b'auth':
                    raise UpstreamError(401, 'upstream_auth_expired', 'TRAE 请重新授权。')
                raise UpstreamError(502, 'upstream_error', 'TRAE 未完成响应。')
            if line.startswith(b'data:'):
                return line.rstrip(b'\r\n')

    def close(self):
        self.reader.close()
        self.sock.close()

    def iter_lines(self, decode_unicode=False, **kwargs):
        try:
            line = self.first
            while True:
                yield line.decode() if decode_unicode else line
                if line == b'data: [DONE]':
                    return
                line = self._read()
        except (OSError, UpstreamError):
            for error in ('data: {"error":{"code":"upstream_error","message":"TRAE stream interrupted"}}', 'data: [DONE]'):
                yield error if decode_unicode else error.encode()
        finally:
            self.close()

    def iter_content(self, **kwargs):
        for line in self.iter_lines(decode_unicode=True):
            yield (line + '\n\n').encode()

    def trae_aggregate(self, model):
        return aggregate_lines(self, model)


def aggregate_lines(response, model):
    text, reasoning, calls = [], [], {}
    finish, usage, ident = '', {}, ''
    for line in response.iter_lines(decode_unicode=True):
        if not line.startswith('data:'):
            continue
        if line[5:].strip() == '[DONE]':
            break
        chunk = json.loads(line[5:])
        if chunk.get('error'):
            raise UpstreamError(502, 'upstream_error', '上游响应中断。')
        ident = chunk.get('id') or ident
        usage = chunk.get('usage') or usage
        for choice in chunk.get('choices') or []:
            delta = choice.get('delta') or choice.get('message') or {}
            text.append(delta.get('content') or '')
            reasoning.append(delta.get('reasoning_content') or '')
            finish = choice.get('finish_reason') or finish
            for i, part in enumerate(delta.get('tool_calls') or []):
                item = calls.setdefault(part.get('index', i), {'type': 'function', 'id': '',
                                        'function': {'name': '', 'arguments': ''}})
                item['id'] = part.get('id') or item['id']
                fn = part.get('function') or {}
                for field in ('name', 'arguments'):
                    item['function'][field] += fn.get(field) or ''
    msg = {'role': 'assistant', 'content': ''.join(text)}
    if not msg['content'].strip() and not calls:
        raise UpstreamError(502, 'upstream_error', '上游没有可见回答。')
    if any(reasoning):
        msg['reasoning_content'] = ''.join(reasoning)
    if calls:
        msg['tool_calls'] = [calls[i] for i in sorted(calls)]
    return {'id': ident, 'object': 'chat.completion', 'created': int(time.time()), 'model': model,
            'choices': [{'index': 0, 'message': msg, 'finish_reason': finish or 'stop'}], 'usage': usage}


def native_chat(port, proof, payload, token, uid):
    request = json.dumps({'body': payload, 'token': token, 'uid': uid}, ensure_ascii=False,
                         separators=(',', ':'), allow_nan=False).encode()
    if len(request) > 16 * 1024 * 1024:
        raise UpstreamError(413, 'request_too_large', 'TRAE 请求过大。')
    key = proof.encode('ascii')
    sock = reader = None
    try:
        sock = socket.create_connection(('127.0.0.1', port), timeout=5)
        reader = sock.makefile('rb')
        nonce = secrets.token_bytes(32)
        sock.sendall(nonce)
        challenge = reader.read(32)
        if len(challenge) != 32:
            raise OSError('handshake')
        pair = nonce + challenge
        sock.sendall(hmac.digest(key, b'guest:' + pair, 'sha256'))
        if not hmac.compare_digest(reader.read(32), hmac.digest(key, b'host:' + pair, 'sha256')):
            raise OSError('handshake')
        sock.settimeout(240)
        sock.sendall(struct.pack('>I', len(request)) + request)
        return NativeResponse(sock, reader)
    except Exception as exc:
        if reader is not None:
            reader.close()
        if sock is not None:
            sock.close()
        if isinstance(exc, UpstreamError):
            raise
        raise UpstreamError(502, 'upstream_transport_error', 'TRAE 本机通道不可用。') from None
