"""Bridge tests: decision cards, inject target choice, GET /api/state."""
from __future__ import annotations

import asyncio
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

aiohttp = pytest.importorskip("aiohttp")

from aiohttp.test_utils import TestClient, TestServer  # noqa: E402

from bridge.server import Bridge, choose_breakdown_van, choose_jam_zone  # noqa: E402
from bridge.state import BridgeState  # noqa: E402
from lib.bus import MemoryBus  # noqa: E402


def _move(oid, frm, to, eta):
    return {"action": "move", "orderId": oid, "fromVan": frm, "toVan": to, "deltaMin": eta,
            "costDeltaMin": -20.0, "riskBefore": 90, "riskAfter": 10, "explain": f"Moved {oid}"}


def _plan(van, version, decision, stops):
    return {"v": 1, "vanId": van, "planVersion": version, "reason": "reassign",
            "simTs": "2026-11-28T12:40:00.000Z", "decision": decision,
            "stops": [{"orderId": o, "seq": i + 1} for i, o in enumerate(stops)], "trace": []}


def test_two_moves_onto_one_van_become_two_cards():
    st = BridgeState()
    m1, m2 = _move("J1", "VAN-01", "VAN-02", -11.2), _move("J2", "VAN-01", "VAN-02", -6.0)
    # dispatcher order: receiving van once per decision, source van once per decision
    st.ingest("dispatch.plan", _plan("VAN-02", 5, m1, ["J1", "J2"]))
    st.ingest("dispatch.plan", _plan("VAN-02", 6, m2, ["J1", "J2"]))
    st.ingest("dispatch.plan", _plan("VAN-01", 9, m1, []))
    st.ingest("dispatch.plan", _plan("VAN-01", 10, m2, []))
    decs = st.snapshot()["decisions"]
    assert sorted(d["decision"]["orderId"] for d in decs) == ["J1", "J2"]
    assert {d["toSeq"] for d in decs} == {1, 2}
    assert all(d["decision"]["deltaMin"] < 0 for d in decs)


def test_choose_breakdown_van():
    stops = {"VAN-01": 2, "VAN-04": 3, "VAN-06": 5}
    assert choose_breakdown_van("VAN-04", stops, set()) == ("VAN-04", None)
    van, note = choose_breakdown_van("VAN-04", dict(stops, **{"VAN-04": 0}), set())
    assert van == "VAN-06" and "VAN-04 has no open stops" in note and "5 open stops" in note
    van, note = choose_breakdown_van("VAN-04", stops, {"VAN-04"})
    assert van == "VAN-06" and "already broken down" in note
    assert choose_breakdown_van("VAN-04", {"VAN-04": 0}, set()) == ("VAN-04", None)


def test_choose_jam_zone():
    spots = [{"zoneId": "SILK_BOARD", "label": "Silk Board junction"},
             {"zoneId": "AGARA", "label": "Agara junction"}]
    assert choose_jam_zone("SILK_BOARD", spots, set()) == ("SILK_BOARD", None)
    zone, note = choose_jam_zone("SILK_BOARD", spots, {"SILK_BOARD"})
    assert zone == "AGARA" and "already jammed" in note


def test_api_state_and_inject_note():
    async def run():
        bus = MemoryBus("t")
        sub = bus.subscribe(["traffic.raw"], "t.watch")
        bridge = Bridge(bus, None)
        bridge.state.ingest("dispatch.plan", _plan("VAN-04", 1, None, []))
        bridge.state.ingest("dispatch.plan", _plan("VAN-07", 1, None, ["A", "B"]))
        async with TestClient(TestServer(bridge.make_app())) as client:
            r = await client.get("/api/state")
            assert r.status == 200
            body = await r.json()
            assert body["type"] == "snapshot" and len(body["plans"]) == 2
            assert body["health"]["ok"] is True
            r = await client.post("/api/inject", json={"kind": "breakdown"})
            res = await r.json()
            assert res["ok"] and res["event"]["vanId"] == "VAN-07"
            assert "VAN-04 has no open stops" in res["note"]
        published = [m for _t, m in sub.poll(0)]
        assert published and published[0]["vanId"] == "VAN-07"
        bridge._stop.set()

    asyncio.run(run())
