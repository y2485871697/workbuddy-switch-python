"""Daiyu: durable sampled credit counters, separate from the daily request ledger."""
from __future__ import annotations

import json
import math
import re
import threading
import time

from . import store

DAY = 86400000
FRESH = 7200000
OPTIONS = {
    'expiry_first': (True, None), 'window_hours': (48, (24, 168)),
    'minimum': (100, (0, 100000)), 'cooldown': (15, (5, 120)),
    'auto_renew': (True, None), 'ahead_days': (7, (1, 7)),
}


def number(v):
    return type(v) in (int, float) and math.isfinite(v) and v >= 0


def valid(k, v):
    _, bounds = OPTIONS[k]
    return (type(v) is bool if not bounds else
            type(v) is int and bounds[0] <= v <= bounds[1])


class CreditBook:
    def __init__(self):
        self.lock = threading.Lock()
        self.path = store.ROOT / 'credit-book.json'
        try:
            data = json.loads(self.path.read_text(encoding='utf8'))
        except FileNotFoundError:
            data = {}
        self.accounts = data.get('accounts', {})
        opts = data.get('trae', {})
        self.options = {k: opts[k] if valid(k, opts.get(k)) else default
                        for k, (default, _) in OPTIONS.items()}
        self.preferred = None
        self.until = 0

    def _save(self, accounts, options):
        store.ROOT.mkdir(mode=0o700, exist_ok=True, parents=True)
        store._atomic_write(self.path, json.dumps(dict(accounts=accounts, trae=options), allow_nan=False))
        self.accounts, self.options = accounts, options

    def configure(self, key, text):
        if key not in OPTIONS or not isinstance(text, str):
            raise ValueError('option')
        if OPTIONS[key][1]:
            value = int(text) if re.fullmatch('[0-9]{1,6}', text) else None
        else:
            value = {'true': True, 'false': False}.get(text)
        if not valid(key, value):
            raise ValueError('value')
        with self.lock:
            self._save(self.accounts, {**self.options, key: value})
            self.preferred = None

    def record(self, doc, report):
        if doc.channel_id not in ('buddy', 'workbuddy', 'trae') or not number(report.get('total')):
            return
        now = int(time.time() * 1000)
        key = store.account_key(doc)
        groups = {}
        for p in report.get('packages', []):
            end, amount = p.get('expires_at'), p.get('remain')
            if number(end) and now < end < 253402300800000 and number(amount) and amount:
                groups[int(end)] = groups.get(int(end), 0) + amount
        with self.lock:
            old = self.accounts.get(key, {})
            row = dict(old, at=now, total=report['total'], packs=sorted(groups.items()))
            # Only count consumption reported by the provider. A disappearing pack,
            # a quota error or a smaller balance is never itself a debit.
            counters = report.get('counters') or {}
            previous = old.get('counters', {})
            spent = report.get('consumed')
            if (counters or number(spent)) and all(number(v) for v in counters.values()):
                delta = sum(max(0, v - previous.get(k, 0)) for k, v in counters.items())
                # TRAE summary and itemized packs are two views, not two charges.
                if number(spent):
                    base = old.get('consumed', spent if 'used' in old else 0)
                    if 'used' in old:
                        # Reappearing packs may already have been billed by the
                        # summary. Use comparable cycles if the summary rolls over.
                        if spent >= base:
                            delta = spent - base
                        elif not previous:
                            delta = 0
                    else:
                        delta = spent
                    row['consumed'] = spent
                elif doc.channel_id == 'trae':
                    if 'used' in old and not previous:
                        delta = 0
                    row.pop('consumed', None)
                row['used'] = round(old.get('used', 0) + delta, 6)
                # Retain high water marks across transient omissions. Retire spent
                # cycles only after their expiry; their usage remains in 'used'.
                row['counters'] = {k: max(v, previous.get(k, 0))
                                   for k, v in {**previous, **counters}.items()
                                   if int(k) == 0 or int(k) > now}
            if row != old:
                self._save({**self.accounts, key: row}, self.options)

    def summary(self, doc, now):
        row = self.accounts.get(store.account_key(doc), {})
        result = dict(used=row.get('used'), sampled=row.get('at', 0))
        if not row or not 0 <= now - result['sampled'] <= FRESH:
            return result
        packs = [(end, amount) for end, amount in row['packs'] if end > now]
        if packs:
            result.update(expiry=packs[0][0], amount=packs[0][1],
                          week_amount=round(sum(a for t, a in packs if t <= now + 7 * DAY), 6))
        return result

    def pick(self, candidates, now, floor, threshold):
        # Called only for new TRAE assignments after the normal eligibility gates.
        with self.lock:
            opt = self.options
            if not opt['expiry_first']:
                return None
            rank = []
            for doc in candidates:
                if doc.channel_id != 'trae':
                    continue
                row = self.accounts.get(store.account_key(doc), {})
                if not 0 <= now - row.get('at', 0) <= FRESH or not row.get('packs'):
                    continue
                end, amount = next(((t, a) for t, a in row['packs'] if t > now), (0, 0))
                total = row['total']
                if (0 < end - now <= opt['window_hours'] * 3600000 and
                        total > floor and total >= threshold and amount >= opt['minimum']):
                    rank.append((end, -amount, -total, doc.uid, doc))
            if not rank:
                return None
            best = min(rank, key=lambda r: r[:4])
            current = next((r for r in rank if r[3] == self.preferred), None)
            if current and (now < self.until or current[0] - best[0] < 900000):
                return current[4]
            self.preferred = best[3]
            self.until = now + opt['cooldown'] * 60000
            return best[4]

    def due(self, doc, now):
        opt = self.options
        if not opt['auto_renew']:
            return False
        exp = doc.token_expires_at
        last = doc.raw.get('traeRenewedAt', 0)
        if number(exp) and exp > now + opt['ahead_days'] * DAY:
            return False
        # A short-lived or unknown token must not rotate on every five-minute tick.
        return (number(exp) and exp <= now + 480000) or not number(last) or not 0 <= now - last < DAY // 2
