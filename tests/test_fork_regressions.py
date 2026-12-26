"""Offline regression tests for the Chat stream and daily task dispatcher."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from wbspy import automation as auto
from wbspy.gateway import _normalize_chat_sse


class TestStream(TestCase):
    def test_empty_placeholders_only(self):
        choice = {"finish_reason": "", "delta": {
            "content": "ok", "refusal": "", "function_call": {"name": "", "arguments": ""}}}
        raw = b"data: " + json.dumps({"choices": [choice]}).encode()
        result = json.loads(_normalize_chat_sse(raw)[5:])["choices"][0]
        self.assertEqual(result, {"finish_reason": None, "delta": {
            "content": "ok", "refusal": None, "function_call": None}})

    def test_terminal_and_nonempty_values_unchanged(self):
        for line in (b'data: [DONE]', b'data: {', b'data: {"error":{},"choices":[{"finish_reason":""}]}',
                     b'data: {"choices":[{"finish_reason":"length","delta":{"refusal":"no"}}]}',
                     b'data: {"choices":[{"delta":{"function_call":{"name":"","arguments":"x"}}}]}'):
            self.assertEqual(_normalize_chat_sse(line), line)


class TestDailyTasks(TestCase):
    def test_only_failed_checkin_is_retried(self):
        docs = [SimpleNamespace(uid=uid, channel_id="buddy", api_ready=True,
                                capabilities={"checkin"}, label=lambda: "example") for uid in ("a", "b")]
        stop, day = Event(), auto._day()
        with (TemporaryDirectory() as tmp,
              patch.object(auto, "HISTORY_PATH", Path(tmp) / "history.json"),
              patch.object(auto, "run_once", side_effect=[{"checkin": "今日已签"}, {"checkin": "失败"}]) as once,
              patch.object(auto, "checkin_sweep", return_value={}) as sweep,
              patch.object(auto, "_notify")):
            due = auto._dispatch(docs, day, print, stop)
            self.assertGreater(due, 0)
            with patch.object(auto.time, "time", return_value=due + 1):
                auto._dispatch(docs, day, print, stop)
                auto._dispatch(docs, day, print, stop)
            self.assertEqual(once.call_count, 2)
            sweep.assert_called_once()
            self.assertEqual(sweep.call_args.args[0], docs[1:])
            history = json.loads(auto.HISTORY_PATH.read_text(encoding="utf-8"))
            self.assertEqual([entry["source"] for entry in history], ["retry", "scheduled"])

    def test_concurrent_run_blocked(self):
        with TemporaryDirectory() as tmp, patch.object(auto, "HISTORY_PATH", Path(tmp) / "history.json"):
            with auto.exclusive(), self.assertRaises(auto.AutomationBusy):
                auto.run_all([])
            self.assertFalse(auto.running())
