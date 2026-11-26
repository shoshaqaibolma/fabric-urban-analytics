import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

pytest.importorskip("telegram")

from urban_analytics.config import load_config  # noqa: E402
from urban_analytics.integrations.dq_bot import bot  # noqa: E402
from urban_analytics.integrations.dq_bot.service import BotState, DQService  # noqa: E402
from urban_analytics.quality import DQReport  # noqa: E402
from urban_analytics.quality.report import ExpectationOutcome, TableResult  # noqa: E402


class FakeBackend:
    name = "fake"

    def __init__(self, fail=False):
        self.cfg = load_config("local")
        self.calls = []
        self.fail = fail

    def run(self, tables, progress=None):
        self.calls.append(tables)
        if progress:
            progress("checking")
        o = ExpectationOutcome("expect_column_values_to_not_be_null", "pickup_at", not self.fail, "critical",
                               {"column": "pickup_at"})
        return DQReport("rid", "local", "fake", "s", "f", [TableResult("taxi_trips", "silver", 10, "full", [o])])


def make_update(chat_id=42):
    msg = MagicMock()
    msg.reply_text = AsyncMock()
    return SimpleNamespace(effective_chat=SimpleNamespace(id=chat_id), message=msg, callback_query=None)


def make_context(service, args=None):
    status = MagicMock()
    status.edit_text = AsyncMock()
    status.delete = AsyncMock()
    b = MagicMock()
    b.send_message = AsyncMock(return_value=status)
    b.send_document = AsyncMock()
    return SimpleNamespace(application=SimpleNamespace(bot_data={"service": service}), bot=b, args=args or [])


@pytest.fixture
def service(tmp_path):
    return DQService(FakeBackend(), BotState.load(tmp_path / "state.json"))


def test_dq_command_runs_backend_and_sends_message_and_html(service, monkeypatch):
    monkeypatch.setenv("TELEGRAM_ALLOWED_CHAT_IDS", "42")
    ctx = make_context(service, ["taxi_trips"])
    asyncio.run(bot.cmd_dq(make_update(), ctx))
    assert service.backend.calls == ["taxi_trips"]
    texts = [c.args[1] for c in ctx.bot.send_message.call_args_list]
    assert any("Running data quality checks" in t for t in texts)
    assert any("Data quality report" in t and "PASSED" in t for t in texts)
    doc = ctx.bot.send_document.call_args.args[1]
    assert doc.filename == "dq_report_rid.html"
    assert service.state.last_report["run_id"] == "rid"            # persisted for /last


def test_unknown_table_is_reported_without_running(service, monkeypatch):
    monkeypatch.delenv("TELEGRAM_ALLOWED_CHAT_IDS", raising=False)
    ctx = make_context(service, ["nope"])
    asyncio.run(bot.cmd_dq(make_update(), ctx))
    assert service.backend.calls == []
    assert "Known tables" in ctx.bot.send_message.call_args.args[1]


def test_unauthorized_chat_is_ignored(service, monkeypatch):
    monkeypatch.setenv("TELEGRAM_ALLOWED_CHAT_IDS", "1,2")
    ctx = make_context(service)
    asyncio.run(bot.cmd_dq(make_update(chat_id=42), ctx))
    assert service.backend.calls == [] and not ctx.bot.send_message.called


def test_subscribe_and_daily_alert(service, monkeypatch):
    monkeypatch.delenv("TELEGRAM_ALLOWED_CHAT_IDS", raising=False)
    upd = make_update(7)
    asyncio.run(bot.cmd_subscribe(upd, make_context(service)))
    assert BotState.load(service.state.path).subscribers == {7}
    service.backend.fail = True
    ctx = make_context(service)
    asyncio.run(bot.daily_report(ctx))
    first = ctx.bot.send_message.call_args_list[0]
    assert first.args[0] == 7 and "CRITICAL" in first.args[1]


def test_application_registers_commands(service):
    app = bot.build_application(token="123:ABC", service=service)
    names = {c for h in app.handlers[0] for c in getattr(h, "commands", [])}
    assert {"dq", "tables", "last", "subscribe", "unsubscribe", "start", "help"} <= names
