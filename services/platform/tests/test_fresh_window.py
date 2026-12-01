"""The fraud payment a caller names may still be in the CDC stream: the agent keeps looking for ~30 s."""

import asyncio
import copy
from datetime import date

import yaml

from lakehouse_platform.call_assist import engine
from lakehouse_platform.call_assist.engine import CallSession, Utterance
from lakehouse_platform.call_assist.evals.run import HERE, FixtureTools
from lakehouse_platform.call_assist.knowledge import ProcedureIndex
from lakehouse_platform.call_assist.signals import RulesExtractor


def _play(lagging_reads: int, delay: float, monkeypatch) -> tuple[list[dict], FixtureTools]:
    spec = yaml.safe_load((HERE / "calls.yaml").read_text())
    case = copy.deepcopy(next(c for c in spec["cases"] if c["name"] == "card_fraud_amount_pinpointed"))
    arrived = case["tools"]["get_recent_transactions"]
    not_yet = {"count": 0, "transactions": []}
    case["tools"]["get_recent_transactions"] = [not_yet] * lagging_reads + [arrived]

    async def no_sleep(_s: float) -> None:
        return None

    monkeypatch.setattr(engine.asyncio, "sleep", no_sleep)
    events: list[dict] = []

    async def emit(ev: dict) -> None:
        events.append(ev)

    tools = FixtureTools(case["tools"])
    session = CallSession(
        "TEST-fresh",
        "alice",
        emit,
        RulesExtractor(),
        ProcedureIndex.default(),
        tools,
        today=lambda: date.fromisoformat(spec["today"]),
        fresh_retry_delay_s=delay,
    )

    async def run() -> None:
        for seq, (speaker, text) in enumerate(case["lines"], start=1):
            await session.on_utterance(Utterance(session.call_id, "alice", seq, speaker, text))

    asyncio.run(run())
    return [e["card"]["title"] for e in events if e["type"] == "card"], tools


def test_payment_arriving_after_ten_seconds_is_still_found(monkeypatch):
    # One early lookup runs before the caller names the amount. Then 4 s between looks: the payment
    # lands on the 5th look for it (~16 s), beyond the old 3-look (8 s) window.
    titles, tools = _play(lagging_reads=5, delay=4.0, monkeypatch=monkeypatch)
    assert "Unrecognised payment located" in titles
    assert tools.calls.count("get_recent_transactions") == 1 + 5


def test_window_is_capped(monkeypatch):
    titles, tools = _play(lagging_reads=50, delay=4.0, monkeypatch=monkeypatch)
    assert "Possible card fraud" in titles
    assert tools.calls.count("get_recent_transactions") == 1 + int(engine.FRESH_WAIT_S // 4.0) + 1


def test_zero_delay_keeps_the_short_retry_count(monkeypatch):
    _, tools = _play(lagging_reads=50, delay=0, monkeypatch=monkeypatch)
    assert tools.calls.count("get_recent_transactions") == 1 + engine.FRESH_RETRIES
