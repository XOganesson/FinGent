"""宏观监测仪表盘后端单测（HKMA 解析、FRED 严格日历变换与 CSV 解析、诚实不可用降级、真实 FOMC 时间轴派生、倒计时、持仓映射与 3 个 HTTP 路由）。"""

from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from Data.providers import macro_dashboard as md
from routers.macro import router as macro_router

SHANGHAI = ZoneInfo("Asia/Shanghai")


@pytest.fixture(autouse=True)
def _reset_cache():
    md.clear_macro_cache()
    yield
    md.clear_macro_cache()


# ───────────────────────── 1. HKMA Open API 解析测试 ─────────────────────────
def test_parse_hkma_hibor_handles_both_field_conventions_and_sorts():
    sample_payload = {
        "header": {"success": True},
        "result": {
            "datasize": 4,
            "records": [
                {
                    "end_of_date": "2026-03-20",
                    "hibor_fixing_1m": "3.42",
                    "hibor_fixing_3m": 3.55,
                    "hibor_overnight": 3.10,
                },
                {
                    "end_of_date": "2026-03-18",
                    "ir_1m_hibor": 3.48,
                    "ir_3m_hibor": "3.60",
                    "ir_overnight_hibor": None,
                },
                {
                    "end_of_date": "2026-03-19",
                    "hibor_fixing_1m": None,
                    "hibor_fixing_3m": "-",
                    "ir_overnight_hibor": "3.15",
                },
                {
                    "end_of_date": "2026-03-17",
                    "ir_1m_hibor": "3.50",
                    "ir_3m_hibor": 3.63,
                    "hibor_overnight": 3.20,
                },
            ],
        },
    }

    parsed = md.parse_hkma_hibor(sample_payload)

    assert [p["date"] for p in parsed["hk_hibor_1m"]] == [
        "2026-03-17",
        "2026-03-18",
        "2026-03-20",
    ]
    assert [p["value"] for p in parsed["hk_hibor_1m"]] == [3.5, 3.48, 3.42]
    assert [p["value"] for p in parsed["hk_hibor_3m"]] == [3.63, 3.6, 3.55]
    assert [p["date"] for p in parsed["hk_hibor_overnight"]] == [
        "2026-03-17",
        "2026-03-19",
        "2026-03-20",
    ]
    assert parsed["hk_hibor_overnight"][1]["value"] == 3.15


def test_parse_hkma_hibor_empty_or_malformed_returns_empty_buckets():
    parsed = md.parse_hkma_hibor({"result": {"records": []}})
    assert parsed == {
        "hk_hibor_1m": [],
        "hk_hibor_3m": [],
        "hk_hibor_overnight": [],
    }


def test_parse_hkma_hibor_supports_fixing_endpoint_end_of_day_schema():
    payload = {
        "result": {
            "records": [
                {
                    "end_of_day": "2026-11-30",
                    "ir_overnight": 4.20214,
                    "ir_1m": 3.27441,
                    "ir_3m": 3.5,
                },
                {
                    "end_of_day": "2026-11-27",
                    "ir_overnight": 3.82179,
                    "ir_1m": 3.13214,
                    "ir_3m": 3.46196,
                },
            ]
        }
    }
    parsed = md.parse_hkma_hibor(payload)
    assert [p["date"] for p in parsed["hk_hibor_3m"]] == ["2026-11-27", "2026-11-30"]
    assert parsed["hk_hibor_3m"][-1]["value"] == 3.5
    assert parsed["hk_hibor_1m"][-1]["value"] == 3.2744


# ───────────────────────── 2. FRED 单位变换与公开 CSV 解析测试 ─────────────────────────
def test_fred_series_transform_chg_skips_missing_month_gaps_and_preserves_negative_nfp():
    # 2025-12 缺失时，2026-01 不得拿 2025-11 做伪单月差值；2025-10 真实负值 -140 必须准确保留
    payload = {
        "observations": [
            {"date": "2025-09-01", "value": "158548"},
            {"date": "2025-10-01", "value": "158408"},
            {"date": "2025-11-01", "value": "158449"},
            {"date": "2025-12-01", "value": "."},
            {"date": "2026-01-01", "value": "158592"},
            {"date": "2026-02-01", "value": "158436"},
        ]
    }
    changed = md.parse_fred_observations(payload, apply_units="chg")
    assert changed == [
        {"date": "2025-10-01", "value": -140.0},
        {"date": "2025-11-01", "value": 41.0},
        {"date": "2026-02-01", "value": -156.0},
    ]


def test_fred_csv_pc1_skips_missing_shutdown_month_without_shifting_yoy():
    # 真实停摆空窗场景：2025-10 CPI 缺失时，2026-10 不得错位取 2025-09 当分母
    csv_text = "\n".join(
        [
            "observation_date,CPIAUCSL",
            "2025-09-01,324.245",
            "2025-10-01,",
            "2025-11-01,325.063",
            "2026-09-01,336.298",
            "2026-10-01,337.476",
            "2026-11-01,337.196",
        ]
    )
    yoy = md.parse_fred_csv(csv_text, apply_units="pc1")
    dates = [p["date"] for p in yoy]
    assert dates == ["2026-09-01", "2026-11-01"]
    assert "2026-10-01" not in dates
    assert yoy[0]["value"] == pytest.approx(3.72)
    assert yoy[1]["value"] == pytest.approx(3.73)


def test_derive_fomc_timeline_from_real_dfedtaru_series():
    series = [
        {"date": "2022-03-16", "value": 0.25},
        {"date": "2022-03-17", "value": 0.50},
        {"date": "2022-05-04", "value": 0.50},
        {"date": "2022-05-05", "value": 1.00},
        {"date": "2024-09-18", "value": 5.50},
        {"date": "2024-09-19", "value": 5.00},
    ]
    timeline = md.derive_fomc_timeline(series, since="2022-01-01")
    assert len(timeline) == 4
    assert timeline[0]["date"] == "2022-03-17"
    assert timeline[0]["action"] == "hike" and timeline[0]["bps"] == 25
    assert timeline[1]["action"] == "hike" and timeline[1]["bps"] == 50
    assert timeline[-1]["date"] == "2024-09-19"
    assert timeline[-1]["action"] == "cut" and timeline[-1]["bps"] == -50
    assert timeline[-1]["rate_after"] == 5.0


# ───────────────────────── 3. 全源失败诚实降级（绝不伪造数据） ─────────────────────────
@pytest.mark.asyncio
async def test_overview_returns_honest_unavailable_without_fake_numbers(monkeypatch):
    async def fail_fred(*args, **kwargs):
        raise RuntimeError("FRED offline")

    async def fail_yahoo(*args, **kwargs):
        raise RuntimeError("Yahoo offline")

    async def fail_hkma(*args, **kwargs):
        raise RuntimeError("HKMA offline")

    async def fail_cn(*args, **kwargs):
        raise RuntimeError("AKShare offline")

    monkeypatch.setattr(md, "fetch_fred_series", fail_fred)
    monkeypatch.setattr(md, "fetch_yahoo_yield_series", fail_yahoo)
    monkeypatch.setattr(md, "fetch_hkma_hibor", fail_hkma)
    monkeypatch.setattr(md, "fetch_cn_macro_akshare", fail_cn)

    overview = await md.get_macro_overview(force_refresh=True)

    indicators = overview["indicators"]
    ids = {ind["id"] for ind in indicators}
    expected_ids = {
        "us_rate",
        "us_cpi",
        "us_nfp",
        "us_unemployment",
        "us_10y",
        "us_3m",
        "hk_hibor_1m",
        "hk_hibor_3m",
        "cn_cpi",
        "cn_lpr_1y",
        "cn_lpr_5y",
    }
    assert expected_ids == ids
    assert overview["live_count"] == 0
    assert overview["total_count"] == len(indicators)
    # 离线时绝不伪造利差与 FOMC 利率时间轴
    assert overview["yield_spread_10y_3m"] is None
    assert overview["rate_timeline"] == []

    for ind in indicators:
        assert ind["available"] is False
        assert ind["live"] is False
        assert ind["status"] == "unavailable"
        assert ind["value"] is None
        assert ind["previous"] is None
        assert ind["change"] is None
        assert ind["as_of"] is None
        assert ind["history"] == []
        assert ind["impact_summary"]
        assert len(ind["affected_holdings"]) >= 1


@pytest.mark.asyncio
async def test_overview_marks_live_when_sources_succeed_and_uses_ttl_cache(monkeypatch):
    calls = {"hkma": 0}

    async def live_fred(series_id: str, **_kwargs):
        if series_id == "DFEDTARU":
            return [
                {"date": "2024-09-18", "value": 5.50},
                {"date": "2024-09-19", "value": 5.00},
            ]
        return []

    async def live_yahoo(symbol: str, **_kwargs):
        if symbol == "^TNX":
            return [{"date": "2026-12-29", "value": 4.20}]
        if symbol == "^IRX":
            return [{"date": "2026-12-29", "value": 4.35}]
        return []

    async def live_hkma(*args, **kwargs):
        calls["hkma"] += 1
        return {
            "hk_hibor_1m": [
                {"date": f"2026-03-0{i}", "value": 3.4 + i * 0.01} for i in range(1, 8)
            ],
            "hk_hibor_3m": [
                {"date": f"2026-03-0{i}", "value": 3.5 + i * 0.01} for i in range(1, 8)
            ],
        }

    async def empty_dict(*args, **kwargs):
        return {}

    monkeypatch.setattr(md, "fetch_fred_series", live_fred)
    monkeypatch.setattr(md, "fetch_yahoo_yield_series", live_yahoo)
    monkeypatch.setattr(md, "fetch_hkma_hibor", live_hkma)
    monkeypatch.setattr(md, "fetch_cn_macro_akshare", empty_dict)

    first = await md.get_macro_overview(force_refresh=False)
    second = await md.get_macro_overview(force_refresh=False)
    assert calls["hkma"] == 1
    assert first is second
    assert first["live_count"] == 5

    by_id = {i["id"]: i for i in first["indicators"]}
    assert by_id["hk_hibor_1m"]["available"] is True
    assert by_id["hk_hibor_1m"]["live"] is True
    assert by_id["hk_hibor_1m"]["value"] == 3.47
    assert by_id["us_cpi"]["available"] is False
    assert by_id["us_cpi"]["value"] is None

    spread = first["yield_spread_10y_3m"]
    assert spread is not None
    assert spread["spread"] == -0.15
    assert spread["inverted"] is True
    assert len(first["rate_timeline"]) == 1
    assert first["rate_timeline"][0]["bps"] == -50

    await md.get_macro_overview(force_refresh=True)
    assert calls["hkma"] == 2


# ───────────────────────── 4. 固定参考时间倒计时测试 ─────────────────────────
def test_macro_calendar_countdown_with_fixed_reference_date():
    fixed_now = datetime(2027, 1, 6, 15, 30, 0, tzinfo=SHANGHAI)
    cal = md.build_macro_calendar(now=fixed_now)

    upcoming = cal["upcoming_releases"]
    assert len(upcoming) >= 3
    nxt = upcoming[0]
    assert nxt["macro_id"] == "US_NFP_20270108"
    assert nxt["category"] == "NFP"
    assert nxt["status"] == "upcoming"
    assert nxt["days_left"] == 2
    assert nxt["hours_left"] == 6
    assert nxt["countdown_label"] == "2 天 6 小时后"
    assert nxt["actual"] is None
    assert "NVDA" in nxt["related_symbols"]

    categories = {item["category"] for item in upcoming}
    assert {"NFP", "CPI", "FOMC"}.issubset(categories)

    recent = cal["recent_releases"]
    assert len(recent) >= 1
    assert recent[0]["status"] == "released"
    assert recent[0]["countdown_label"] == "已公布"


# ───────────────────────── 5. 组合持仓传导映射测试 ─────────────────────────
def test_match_indicator_holdings_reads_config_portfolios_yaml():
    us_cpi_holdings = md.match_indicator_holdings("us_cpi")
    symbols = {h["symbol"] for h in us_cpi_holdings}
    assert {"NVDA", "MSFT", "AAPL", "TSM", "ASML"}.issubset(symbols)

    nvda = next(h for h in us_cpi_holdings if h["symbol"] == "NVDA")
    assert nvda["portfolio_name"] == "北美科技成长组合"
    assert nvda["weight"] == pytest.approx(0.14)
    assert nvda["sensitivity"] == "高"
    assert nvda["note"]

    rank = {"高": 0, "中": 1, "低": 2}
    ranks = [rank[h["sensitivity"]] for h in us_cpi_holdings]
    assert ranks == sorted(ranks)


# ───────────────────────── 6. 三个 HTTP 路由集成测试 ─────────────────────────
def test_macro_router_endpoints(monkeypatch):
    async def empty_list(*args, **kwargs):
        return []

    async def empty_dict(*args, **kwargs):
        return {}

    monkeypatch.setattr(md, "fetch_fred_series", empty_list)
    monkeypatch.setattr(md, "fetch_yahoo_yield_series", empty_list)
    monkeypatch.setattr(md, "fetch_hkma_hibor", empty_dict)
    monkeypatch.setattr(md, "fetch_cn_macro_akshare", empty_dict)

    app = FastAPI()
    app.include_router(macro_router)
    client = TestClient(app)

    r_overview = client.get("/api/v1/macro/overview")
    assert r_overview.status_code == 200
    body = r_overview.json()
    assert body["success"] is True
    assert len(body["indicators"]) == 11
    assert body["yield_spread_10y_3m"] is None
    assert body["rate_timeline"] == []

    r_refresh = client.get("/api/v1/macro/overview", params={"refresh": "true"})
    assert r_refresh.status_code == 200
    assert r_refresh.json()["success"] is True

    r_series = client.get("/api/v1/macro/series/hk_hibor_1m")
    assert r_series.status_code == 200
    series_body = r_series.json()
    assert series_body["success"] is True
    assert series_body["indicator"]["id"] == "hk_hibor_1m"
    assert series_body["indicator"]["available"] is False
    assert series_body["indicator"]["value"] is None
    assert series_body["indicator"]["history"] == []
    assert len(series_body["indicator"]["affected_holdings"]) >= 1

    r_missing = client.get("/api/v1/macro/series/unknown_metric")
    assert r_missing.status_code == 404

    r_cal = client.get("/api/v1/macro/calendar")
    assert r_cal.status_code == 200
    cal_body = r_cal.json()
    assert cal_body["success"] is True
    assert isinstance(cal_body["upcoming_releases"], list)
    assert isinstance(cal_body["recent_releases"], list)
