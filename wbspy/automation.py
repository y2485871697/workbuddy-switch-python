"""积分自动化：覆盖全部积分项的每日托管。

覆盖清单（对齐 dsh-xdpool upstream.ts / WorkBuddy-Switch rewards·task-runner）：

1. 猫猫领养（未领养则 agreement→first，旅行前置）
2. 每日签到 daily-checkin
3. 成长任务：accept 待做任务 + claim 已完成奖励
4. 连登兑换：streak 全档位已解锁未领取的自动 redeem
5. 幸运抽奖：lottery chances 抽完
6. 猫猫旅行：arrived→claim(带 record_id)；idle→depart
7. 补签卡：heatmap 昨日断签且卡有余 → makeup-cards/use

调度：`run_once` 单账号一轮（每项独立重试）；`loop` 固定间隔；`schedule`
每日定点（读 config.json automation.daily_at）；Web 端用 `poll_worker`——
interval 模式每 N 分钟查签到接口、未签且开关开则补签（automation.
interval_minutes，默认 120），daily 模式每天定点全量托管；每轮结果可推送
webhook（automation.notify_url，POST JSON）。
"""

from __future__ import annotations

import datetime as _dt
import os
import tempfile
import threading
from contextlib import contextmanager
import json
import time
import urllib.request
from typing import Callable

from .document import Document
from .store import load_config
from .upstream import UpstreamError, WorkBuddyClient

MAX_RETRY = 2


def _retry(fn, label: str, log: Callable[[str], None], summary: dict,
           tries: int = MAX_RETRY):
    """单项动作重试；结果写进 summary。"""
    for attempt in range(1, tries + 1):
        try:
            return fn()
        except UpstreamError as exc:
            if exc.status == 401 or attempt == tries:
                summary[label] = f"失败：{exc.message}"
                log(f"    {label}: 失败 - {exc.message}")
                return None
            time.sleep(2 * attempt)
        except Exception as exc:                          # 网络抖动等
            if attempt == tries:
                summary[label] = f"失败：{exc}"
                log(f"    {label}: 失败 - {exc}")
                return None
            time.sleep(2 * attempt)


def run_once(doc: Document, log: Callable[[str], None] = print) -> dict:
    """对单个账号跑一轮全部积分动作。"""
    summary: dict[str, str] = {}
    if "checkin" not in doc.capabilities or not doc.api_ready:
        summary["skip"] = f"渠道 {doc.channel_name} 未声明签到能力或无明文 token，跳过活动"
        return summary
    if doc.channel_id != "buddy":
        # 非 WorkBuddy 渠道：各渠道专用签到客户端（benefits.py），本身幂等
        from .benefits import checkin_other
        log(f"· {doc.label()}：")
        try:
            summary.update(checkin_other(doc, log=log))
        except UpstreamError as exc:
            summary["checkin"] = f"失败：{exc.message}"
            log(f"    checkin: 失败 - {exc.message}")
        return summary
    client = WorkBuddyClient(doc)
    log(f"· {doc.label()}：")

    # 1. 猫猫领养（旅行前置）
    result = _retry(lambda: client.buddy_ensure(), "buddy", log, summary)
    if result:
        summary["buddy"] = result

    # 2. 每日签到
    def _checkin():
        if client.checkin_status().get("checked_in"):
            return "今日已签"
        r = client.checkin()
        return "已签" if r.get("already") else f"+{r.get('credit')} 积分"
    result = _retry(_checkin, "checkin", log, summary)
    if result:
        summary["checkin"] = result

    # 3. 成长任务：claim 可领的 + accept 未接的攒进度
    def _tasks():
        tasks = client.growth_tasks()
        earned = []
        for t in tasks:
            if t["claimable"]:
                r = client.claim_task(t["code"])
                if not r.get("already"):
                    earned.append(str(r.get("credit") or "?"))
        accepted = [t["code"] for t in tasks if t.get("accept_needed")]
        accepted_n = 0
        if accepted:
            try:
                client.accept_tasks(accepted)
                accepted_n = len(accepted)
            except UpstreamError:
                pass
        done_n = sum(1 for t in tasks if t.get("progress_done") and not t["claimed"])
        got = "+".join(earned) if earned else "0"
        msg = "claimed %d items (+%s)" % (len(earned), got)
        if accepted_n:
            msg += ", accepted %d" % accepted_n
        if done_n:
            msg += ", %d ready to claim" % done_n
        return msg
    result = _retry(_tasks, "tasks", log, summary)
    if result:
        summary["tasks"] = result

    # 4. 连登兑换
    def _streak():
        redeemed = client.redeem_streak_available()
        info = client.streak_full()
        tail = f"，连登 {info['days']} 天" + (
            f"，距下一档 {info['next_tier_remaining']} 天" if info.get("next_tier_remaining") else "")
        return f"兑换 {len(redeemed)} 档{tail}" if redeemed else f"无可兑换{tail}"
    result = _retry(_streak, "streak", log, summary)
    if result:
        summary["streak"] = result

    # 5. 幸运抽奖
    def _lottery():
        prizes = client.lottery_draw_all()
        return f"抽了 {len(prizes)} 次" if prizes else "无抽奖次数"
    result = _retry(_lottery, "lottery", log, summary)
    if result:
        summary["lottery"] = result

    # 6. 猫猫旅行（claim 带 record_id；出发选地点 4，奖励相同）
    def _travel():
        state = client.travel_status()
        if state["state"] == "arrived":
            claim = client.travel_claim(state.get("record_id"))
            summary["travel"] = f"领取 +{claim.get('credit')} 积分"
            state = client.travel_status()
        if state["state"] == "idle":
            # 领完礼物、出发前的空档开能量盲盒：开 Buddy 会覆盖旅行记录（88lin
            # 契约），只有明确 idle 才能开；名额用完不出发但盲盒照开。
            # 返回值非 str（异常兜底）时忽略，失败不挡出发。
            box = client.buddy_box_open()
            if isinstance(box, str) and box:
                summary["buddy_box"] = box
            if not state.get("daily_limit_reached"):
                client.travel_depart(4)
                return summary.get("travel") or "已出发（古镇客栈）"
            return summary.get("travel") or "今日旅行名额已用完"
        return summary.get("travel") or f"状态：{state['state']}"
    result = _retry(_travel, "travel", log, summary)
    if result:
        summary["travel"] = result

    # 7. 补签卡
    def _makeup():
        missed = client.heatmap_missed_yesterday()
        if not missed:
            return "昨日无断签"
        info = client.streak_full()
        if not info.get("makeup_cards"):
            return "昨日断签但无补签卡"
        client.use_makeup_card(missed)
        return f"已补签 {missed}"
    result = _retry(_makeup, "makeup", log, summary)
    if result:
        summary["makeup"] = result

    return summary


_BUSY = threading.Lock()
_SOURCES = {"manual": "手动", "scheduled": "自动", "retry": "自动补签", "other": "其他入口"}


class AutomationBusy(Exception):
    pass


def running():
    return _BUSY.locked()


@contextmanager
def exclusive():
    # The in-process lock also exposes mobile runs to the Web status endpoint.
    if not _BUSY.acquire(blocking=False):
        raise AutomationBusy("上一轮自动化仍在运行")
    try:
        HISTORY_PATH.parent.mkdir(parents=True, exist_ok=True)
        with HISTORY_PATH.with_suffix('.lock').open('a') as fp:
            if os.name == 'posix':
                import fcntl
                try:
                    fcntl.flock(fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    raise AutomationBusy("另一个进程正在运行自动化") from None
            yield
    finally:
        _BUSY.release()


def _write_json(path, data):
    fd, name = tempfile.mkstemp(dir=path.parent, prefix='.wbspy-auto-')
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as fp:
            json.dump(data, fp, ensure_ascii=False, indent=1)
            fp.flush()
            os.fsync(fp.fileno())
        os.replace(name, path)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def run_all(documents: list[Document], log: Callable[[str], None] = print, *, source="other") -> dict[str, dict]:
    with exclusive():
        return _run_locked(documents, log, source)


def _run_locked(documents, log, source):
    out, lines = {}, []
    def _log(msg):
        lines.append(f"{time.strftime('%H:%M:%S')}  {msg}")
        log(msg)
    if not documents:
        _log("账号池为空，本轮跳过")
        return out
    _log(f"【{_SOURCES[source]}】{time.strftime('%Y-%m-%d')} · " +
         ("只复查失败的签到" if source == "retry" else "完整自动化开始"))
    for doc in documents:
        if doc.uid in out:
            continue
        try:
            if source == 'retry':
                # checkin_sweep queries upstream before any write; never replay other rewards.
                r = checkin_sweep([doc], _log)
                out[doc.uid] = {"checkin": r.get(doc.uid, "今日已签")}
            else:
                out[doc.uid] = run_once(doc, _log)
        except Exception as exc:
            out[doc.uid] = {"error": "失败：" + type(exc).__name__}
            _log(f"账号执行异常：{type(exc).__name__}，继续下一账号。")
    _log(f"【{_SOURCES[source]}】本轮结束，共 {len(out)} 个账号。")
    _append_history(out, lines, documents, source)
    print(f'[automation] source={source} accounts={len(out)} checkin_failed={len(_failed(out))}', flush=True)
    try:
        _notify(out, _log)
    except Exception as exc:
        _log(f"通知异常：{type(exc).__name__}")
    return out


# -- 运行历史（落盘，所有触发入口共用） ------------------------------------------

HISTORY_PATH = __import__("pathlib").Path.home() / ".wbspy" / "automation-history.json"
HISTORY_KEEP = 30


def _append_history(results: dict[str, dict], lines: list[str],
                    documents: list[Document], source="other") -> None:
    """原子替换历史；失败只记类型，不重放已执行的任务。"""
    try:
        labels = {d.uid: d.label() for d in documents}
        entry = {
            "source": source,
            "at": int(time.time() * 1000),
            "results": [{"uid": uid, "label": labels.get(uid, uid), "summary": summary}
                        for uid, summary in results.items()],
            "log": lines[-80:],
        }
        hist: list = []
        if HISTORY_PATH.exists():
            try:
                hist = json.loads(HISTORY_PATH.read_text(encoding="utf-8"))
            except (json.JSONDecodeError, OSError, UnicodeDecodeError):
                hist = []
        hist.insert(0, entry)
        HISTORY_PATH.parent.mkdir(parents=True, exist_ok=True)
        _write_json(HISTORY_PATH, hist[:HISTORY_KEEP])
    except Exception as exc:
        print(f"自动化历史保存失败：{type(exc).__name__}", flush=True)


def _notify(result: dict, log: Callable[[str], None]) -> None:
    """轮次结果推送 webhook（config automation.notify_url），失败静默。"""
    url = (load_config().get("automation") or {}).get("notify_url")
    if not url:
        return
    try:
        req = urllib.request.Request(
            url, data=json.dumps({"event": "wbspy_automation", "result": result}).encode(),
            headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=10)
        log("通知已推送。")
    except Exception as exc:
        log(f"通知推送失败：{exc}")


def loop(documents: list[Document], interval_hours: float = 6.0,
         log: Callable[[str], None] = print) -> None:  # pragma: no cover
    log(f"自动化已启动：每 {interval_hours:g} 小时一轮，Ctrl+C 退出。")
    while True:
        log(f"— {time.strftime('%Y-%m-%d %H:%M:%S')} 开始本轮 —")
        try:
            run_all(documents, log)
        except Exception as exc:
            log(f"本轮异常：{exc}")
        time.sleep(interval_hours * 3600)


def seconds_until(hour: int, minute: int = 0) -> float:
    now = _dt.datetime.now()
    target = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
    if target <= now:
        target += _dt.timedelta(days=1)
    return (target - now).total_seconds()


def schedule(documents: list[Document],
             log: Callable[[str], None] = print) -> None:  # pragma: no cover
    """每日定点托管（读 config automation.daily_at，默认 09:00）。"""
    cfg = (load_config().get("automation") or {})
    hh, mm = ("09:00" if not cfg.get("daily_at") else str(cfg["daily_at"])).split(":")[:2]
    log(f"自动化定点托管：每日 {hh}:{mm} 执行（Ctrl+C 退出）。")
    while True:
        wait = seconds_until(int(hh), int(mm))
        log(f"下一轮：{time.strftime('%m-%d %H:%M', time.localtime(time.time() + wait))}")
        time.sleep(max(1, wait))
        try:
            run_all(documents, log)
        except Exception as exc:
            log(f"本轮异常：{exc}")
        time.sleep(60)                                    # 避免整点重入


# -- Web 端签到轮询 ---------------------------------------------------------------

DEFAULT_POLL_MINUTES = 120                             # 默认每 2 小时


def _poll_cfg() -> dict:
    """读取托管配置（config automation），非法值兜底并 clamp。"""
    cfg = (load_config().get("automation") or {})
    mode = "daily" if cfg.get("mode") == "daily" else "interval"
    try:
        minutes = int(cfg.get("interval_minutes") or DEFAULT_POLL_MINUTES)
    except (TypeError, ValueError):
        minutes = DEFAULT_POLL_MINUTES
    minutes = max(5, min(1440, minutes))               # 5 分钟 ~ 24 小时
    daily_at = str(cfg.get("daily_at") or "09:00")
    if ":" not in daily_at:
        daily_at = "09:00"
    return {"mode": mode, "interval_minutes": minutes, "daily_at": daily_at}


def checkin_sweep(documents: list[Document],
                  log: Callable[[str], None] = print) -> dict[str, str]:
    """签到兜底：只查签到接口，未签的补签，已签的不打扰。

    返回 uid -> 结果描述（仅含发生补签或出错的账号）。
    """
    out: dict[str, str] = {}
    acted = False
    for doc in documents:
        if "checkin" not in doc.capabilities or not doc.api_ready:
            continue
        try:
            if doc.channel_id != "buddy":
                # 非 WorkBuddy 渠道：状态与领取合在签到客户端里，幂等
                from .benefits import sweep_other
                r = sweep_other(doc, log=log)
                if "skip" in r:
                    continue
                got = str(r.get("checkin") or "")
                if "已签" in got or "已领" in got:
                    continue                     # 已签的不打扰（与 buddy 渠道同语义）
                out[doc.uid] = got
                log(f"· {doc.label()}：{got}")
                acted = True
                continue
            client = WorkBuddyClient(doc)
            if client.checkin_status().get("checked_in"):
                continue
            r = client.checkin()
            got = f"+{r.get('credit')} 积分" if not r.get("already") else "补签成功"
            out[doc.uid] = got
            log(f"· {doc.label()}：轮询补签 {got}")
            acted = True
        except Exception as exc:
            out[doc.uid] = f"失败：{exc}"
            log(f"· {doc.label()}：签到查询失败 - {exc}")
            acted = True
    if not acted:
        log("轮询签到：全部账号今日已签，无需补签。")
    return out


# One durable reservation per local calendar day. A restart during a full run
# never replays ambiguous rewards: only check-in is safe to reconcile.
_RETRY_DELAYS = (300, 900)


def _day():
    return time.strftime('%Y-%m-%d')


def _load_day(day):
    path = HISTORY_PATH.with_name('automation-daily.json')
    try:
        state = json.loads(path.read_text(encoding='utf-8'))
    except FileNotFoundError:
        state = {}
    if state.get('day') != day:
        state = {'day': day}
    return path, state


def _eligible(accounts):
    return [d for d in accounts if d.channel_id == 'buddy' and d.api_ready
            and 'checkin' in d.capabilities]


def _failed(results):
    return [str(uid) for uid, item in results.items()
            if 'error' in item or str(item.get('checkin', '失败')).startswith('失败')]


def _dispatch(accounts, day, log, stop, interval=False):
    """Under the same lock as manual/mobile runs. Return retry epoch or zero."""
    with exclusive():
        if stop.is_set() or day != _day():
            return 0
        path, state = _load_day(day)
        docs = _eligible(accounts)
        if not state.get('reserved'):
            if not docs:
                log('没有已授权且支持签到的 WorkBuddy 账号，本轮跳过。')
                return 0
            # Legacy records have no source: require evidence of all seven tasks.
            prior = {}
            if HISTORY_PATH.exists():
                for entry in json.loads(HISTORY_PATH.read_text(encoding='utf-8')):
                    if entry.get('source') == 'retry':
                        continue
                    if time.strftime('%Y-%m-%d', time.localtime(entry['at']/1000)) != day:
                        continue
                    for r in entry['results']:
                        summary = r['summary']
                        required = {'buddy', 'checkin', 'tasks', 'streak', 'lottery', 'travel', 'makeup'}
                        if required.issubset(summary):
                            prior.setdefault(str(r['uid']), summary)
            seen = {str(d.uid): prior[str(d.uid)] for d in docs if str(d.uid) in prior}
            todo = [d for d in docs if str(d.uid) not in seen]
            state.update(reserved=True, pending=[str(d.uid) for d in docs],
                         attempts=0, retry_at=time.time()+_RETRY_DELAYS[0])
            _write_json(path, state)
            if seen:
                msg = f'【自动】今日已完整执行 {len(seen)} 个账号，不重复执行完整任务。'
                log(msg)
                print('[automation] ' + msg, flush=True)
            results = _run_locked(todo, log, 'scheduled') if todo else {}
            state['pending'] = _failed(results) + _failed(seen)
            state['retry_at'] = time.time()+_RETRY_DELAYS[0] if state['pending'] else 0
        elif state['pending'] and state['attempts'] < len(_RETRY_DELAYS):
            if time.time() < state['retry_at']:
                return state['retry_at']
            todo = [d for d in docs if str(d.uid) in state['pending']]
            state['attempts'] += 1
            n = state['attempts']
            state['retry_at'] = time.time()+_RETRY_DELAYS[n] if n < len(_RETRY_DELAYS) else 0
            _write_json(path, state)
            results = _run_locked(todo, log, 'retry') if todo else {}
            missing = sorted(set(state['pending']) - {str(k) for k in results})
            state['pending'] = _failed(results) + missing
            if not state['pending']:
                state['retry_at'] = 0
            elif not state['retry_at']:
                log(f'自动补签已达上限，仍有 {len(state["pending"])} 个账号需检查。')
        else:
            if interval and docs:
                checkin_sweep(docs, log)
            return 0
        _write_json(path, state)
        return state['retry_at']


def poll_worker(log: Callable[[str], None], stop) -> None:
    """Daily full run, or first interval of each day full + later check-in sweeps."""
    from .store import load_accounts
    def report(msg):
        log(msg)
        print('[automation] ' + msg, flush=True)
    report('自动化托管：已启动。')
    while not stop.is_set():
        try:
            cfg = _poll_cfg()
            daily = cfg['mode'] == 'daily'
            day = _day()
            if daily:
                h, m = map(int, cfg['daily_at'].split(':')[:2])
                now = _dt.datetime.now()
                target = now.replace(hour=h, minute=m, second=0, microsecond=0)
                if now < target:
                    report('每日定点托管：下一轮 ' + target.strftime('%m-%d %H:%M'))
                    if stop.wait(max(0.1, (target-now).total_seconds())):
                        return
            if stop.is_set() or day != _day():
                continue
            if daily:
                report('每日定点托管：开始核对当日任务。')
            retry_at = _dispatch(load_accounts(), day, log, stop, interval=not daily)
            if retry_at and day == _day():
                delay = max(1, retry_at - time.time())
                if daily:
                    delay = min(delay, seconds_until(h, m))
                report('自动补签：下次检查 ' + time.strftime('%m-%d %H:%M',time.localtime(time.time()+delay)))
            elif daily:
                delay = seconds_until(h, m)
                report('每日定点托管：下一轮 ' + time.strftime('%m-%d %H:%M',time.localtime(time.time()+delay)))
            else:
                delay = cfg['interval_minutes'] * 60
                log('轮询签到：下一轮 ' + time.strftime('%m-%d %H:%M',time.localtime(time.time()+delay)))
            stop.wait(max(1, delay))
        except AutomationBusy:
            log('自动化正在执行，稍后复查。')
            stop.wait(30)
        except Exception as exc:
            report(f'轮询异常：{type(exc).__name__}，60 秒后复查。')
            stop.wait(60)
