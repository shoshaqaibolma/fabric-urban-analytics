"""Telegram wiring (python-telegram-bot v21+). Configuration via environment variables:

TELEGRAM_BOT_TOKEN          bot token from @BotFather (required)
TELEGRAM_ALLOWED_CHAT_IDS   comma separated chat ids allowed to use the bot (empty = anyone; not recommended)
DQ_BACKEND                  local | fabric (see backends.py)
DQ_DAILY_REPORT_TIME        HH:MM (UTC) for the subscriber report, default 07:30; empty disables
DQ_STATE_FILE               where subscriptions / last report are stored, default ./.dq_bot_state.json
UA_ENV                      environment config (dev/prod -> OneLake, local -> ./.lake)
"""

from __future__ import annotations

import asyncio
import datetime as dt
import io
import logging
import os

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, InputFile, Update
from telegram.constants import ParseMode
from telegram.ext import Application, CallbackQueryHandler, CommandHandler, ContextTypes

from .backends import make_backend
from .service import HELP, BotState, DQService

log = logging.getLogger(__name__)

KEYBOARD = InlineKeyboardMarkup([
    [InlineKeyboardButton("▶️ Run all checks", callback_data="dq:all")],
    [InlineKeyboardButton("🥈 Silver", callback_data="dq:silver"),
     InlineKeyboardButton("🥇 Gold", callback_data="dq:gold")],
    [InlineKeyboardButton("🚕 Taxi trips", callback_data="dq:taxi_trips"),
     InlineKeyboardButton("🌦 Weather", callback_data="dq:weather_hourly"),
     InlineKeyboardButton("🌫 Air quality", callback_data="dq:air_quality_measurements")],
    [InlineKeyboardButton("🕘 Last report", callback_data="last")],
])


def allowed_chats() -> set[int]:
    raw = os.environ.get("TELEGRAM_ALLOWED_CHAT_IDS", "")
    return {int(x) for x in raw.split(",") if x.strip()}


def authorized(update: Update) -> bool:
    allow = allowed_chats()
    return not allow or (update.effective_chat is not None and update.effective_chat.id in allow)


async def send_report(bot, chat_id: int, report, header: str = "") -> None:
    text = (header + "\n" if header else "") + report.to_telegram_html()
    await bot.send_message(chat_id, text, parse_mode=ParseMode.HTML, disable_web_page_preview=True)
    doc = InputFile(io.BytesIO(report.to_html().encode("utf-8")), filename=f"dq_report_{report.run_id}.html")
    await bot.send_document(chat_id, doc, caption="Full report (open in a browser)")


async def run_and_reply(update: Update, context: ContextTypes.DEFAULT_TYPE, targets: str | None) -> None:
    svc: DQService = context.application.bot_data["service"]
    chat_id = update.effective_chat.id
    try:
        svc.validate_targets(targets)
    except KeyError as exc:
        await context.bot.send_message(chat_id, f"❓ {exc.args[0]}")
        return
    status = await context.bot.send_message(chat_id, f"⏳ Running data quality checks: <b>{targets or 'all'}</b>…",
                                            parse_mode=ParseMode.HTML)
    loop = asyncio.get_running_loop()

    def progress(msg: str) -> None:  # called from the worker thread
        asyncio.run_coroutine_threadsafe(
            status.edit_text(f"⏳ Running checks: <b>{targets or 'all'}</b>\n<i>{msg}</i>", parse_mode=ParseMode.HTML),
            loop)

    try:
        report = await asyncio.to_thread(svc.run, targets, progress)
    except Exception as exc:
        log.exception("DQ run failed")
        await status.edit_text(f"🛑 Data quality run failed: <code>{str(exc)[:500]}</code>", parse_mode=ParseMode.HTML)
        return
    await status.delete()
    await send_report(context.bot, chat_id, report)


# ------------------------------------------------------------------ handlers
async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not authorized(update):
        await update.message.reply_text(f"⛔ This chat ({update.effective_chat.id}) is not allowed to use this bot.")
        return
    await update.message.reply_text(HELP, parse_mode=ParseMode.HTML, reply_markup=KEYBOARD)


async def cmd_whoami(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await update.message.reply_text(f"chat id: <code>{update.effective_chat.id}</code>", parse_mode=ParseMode.HTML)


async def cmd_dq(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not authorized(update):
        return
    svc: DQService = context.application.bot_data["service"]
    await run_and_reply(update, context, svc.parse_targets(context.args or []))


async def cmd_tables(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not authorized(update):
        return
    svc: DQService = context.application.bot_data["service"]
    await update.message.reply_text(svc.tables_text(), parse_mode=ParseMode.HTML)


async def cmd_last(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not authorized(update):
        return
    svc: DQService = context.application.bot_data["service"]
    report = svc.last_report()
    if report is None:
        await context.bot.send_message(update.effective_chat.id, "No report yet - run /dq first.")
    else:
        await send_report(context.bot, update.effective_chat.id, report, header="🕘 <i>last report</i>")


async def cmd_subscribe(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not authorized(update):
        return
    svc: DQService = context.application.bot_data["service"]
    svc.state.subscribers.add(update.effective_chat.id)
    svc.state.save()
    when = os.environ.get("DQ_DAILY_REPORT_TIME", "07:30")
    await update.message.reply_text(f"🔔 Subscribed: daily report at {when} UTC + alerts on critical failures.")


async def cmd_unsubscribe(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    svc: DQService = context.application.bot_data["service"]
    svc.state.subscribers.discard(update.effective_chat.id)
    svc.state.save()
    await update.message.reply_text("🔕 Unsubscribed.")


async def on_button(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    await query.answer()
    if not authorized(update):
        return
    if query.data == "last":
        await cmd_last(update, context)
    elif query.data.startswith("dq:"):
        target = query.data[3:]
        await run_and_reply(update, context, None if target == "all" else target)


async def daily_report(context: ContextTypes.DEFAULT_TYPE) -> None:
    svc: DQService = context.application.bot_data["service"]
    if not svc.state.subscribers:
        return
    try:
        report = await asyncio.to_thread(svc.run, None, None)
    except Exception as exc:
        for chat in svc.state.subscribers:
            await context.bot.send_message(chat, f"🛑 Scheduled data quality run failed: {exc}")
        return
    header = "🚨 <b>CRITICAL data quality failures</b>" if report.has_critical_failures else "📅 <i>daily report</i>"
    for chat in svc.state.subscribers:
        await send_report(context.bot, chat, report, header=header)


def build_application(token: str | None = None, service: DQService | None = None) -> Application:
    token = token or os.environ["TELEGRAM_BOT_TOKEN"]
    service = service or DQService(make_backend(), BotState.load(os.environ.get("DQ_STATE_FILE", ".dq_bot_state.json")))
    app = Application.builder().token(token).build()
    app.bot_data["service"] = service
    app.add_handler(CommandHandler(["start", "help"], cmd_start))
    app.add_handler(CommandHandler("whoami", cmd_whoami))
    app.add_handler(CommandHandler(["dq", "report"], cmd_dq))
    app.add_handler(CommandHandler("tables", cmd_tables))
    app.add_handler(CommandHandler("last", cmd_last))
    app.add_handler(CommandHandler("subscribe", cmd_subscribe))
    app.add_handler(CommandHandler("unsubscribe", cmd_unsubscribe))
    app.add_handler(CallbackQueryHandler(on_button))
    when = os.environ.get("DQ_DAILY_REPORT_TIME", "07:30")
    if when and app.job_queue is not None:
        hh, mm = (int(x) for x in when.split(":"))
        app.job_queue.run_daily(daily_report, time=dt.time(hh, mm, tzinfo=dt.timezone.utc), name="daily_dq")
    return app
