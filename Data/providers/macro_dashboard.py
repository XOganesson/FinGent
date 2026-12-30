"""宏观监测仪表盘数据提供层（US / HK / CN 多源真实数据拉取 + 诚实降级 + 持仓传导映射）。

数据源策略（严格真实数据，绝不伪造兜底数值）：
- 美联储 FRED 官方数据：
  - 已配置 FRED_API_KEY 时优先调用 FRED JSON API；
  - 未配置 Key 或 API 失败时自动通过官方免 Key CSV（fredgraph.csv）拉取
    DFEDTARU / CPIAUCSL / PAYEMS / UNRATE，并由真实 DFEDTARU 序列派生 FOMC 利率周期轴；
- Yahoo Finance 直连（免 Key，通过 Data/providers/yahoo_us.py::fetch_daily_bars 拉取 ^TNX / ^IRX）；
- 香港金融管理局 HKMA Open API（免费免 Key，实时拉取 1M / 3M HIBOR）；
- AKShare 进程隔离层（可选拉取中国 CPI 与 1Y / 5Y LPR）；
- 单源离线或失败时诚实返回 ``available=False / value=None / status="unavailable"``，
  绝不使用写死的虚构数字冒充官方统计机构数据。
"""

from __future__ import annotations

import asyncio
import csv
import io
import math
import os
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Literal
from zoneinfo import ZoneInfo

import httpx

from Data.providers.ak_isolated import ak_call
from Data.providers.yahoo_us import fetch_daily_bars
from Sentinel.macro_calendar import DEFAULT_CALENDAR_PATH, load_macro_calendar
from Sentinel.portfolios import DEFAULT_PORTFOLIOS_PATH, load_portfolios
from Sentinel.schemas import Portfolio

Region = Literal["US", "HK", "CN"]

SHANGHAI = ZoneInfo("Asia/Shanghai")
CACHE_TTL_SECONDS = 300.0
HISTORY_TAIL_POINTS = 30

FRED_OBSERVATIONS_URL = "https://api.stlouisfed.org/fred/series/observations"
FRED_PUBLIC_CSV_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv"
HKMA_HIBOR_URL = (
    "https://api.hkma.gov.hk/public/market-data-and-statistics/"
    "daily-monetary-statistics/daily-figures-interbank-liquidity?pagesize=60"
)
HKMA_HIBOR_FIXING_URL = (
    "https://api.hkma.gov.hk/public/market-data-and-statistics/"
    "monthly-statistical-bulletin/er-ir/hk-interbank-ir-daily"
    "?segment=hibor.fixing&pagesize=60"
)

# ───────────────────────── 指标元信息（不含任何写死数值） ─────────────────────────
_INDICATOR_SPECS: list[dict[str, Any]] = [
    {
        "id": "us_rate",
        "name": "美国联邦基金利率目标上限",
        "region": "US",
        "category": "利率",
        "unit": "%",
        "source_name": "Federal Reserve (FRED DFEDTARU)",
        "source_url": "https://fred.stlouisfed.org/series/DFEDTARU",
        "fred_series": "DFEDTARU",
        "fred_units": "lin",
        "impact_summary": (
            "全球无风险利率定价锚。政策利率抬升推高权益贴现率并压制高估值科技与半导体成长倍数；"
            "降息周期则改善流动性与估值弹性。"
        ),
    },
    {
        "id": "us_cpi",
        "name": "美国 CPI 同比",
        "region": "US",
        "category": "通胀",
        "unit": "%",
        "source_name": "U.S. Bureau of Labor Statistics (FRED CPIAUCSL)",
        "source_url": "https://fred.stlouisfed.org/series/CPIAUCSL",
        "fred_series": "CPIAUCSL",
        "fred_units": "pc1",
        "impact_summary": (
            "直接牵动美联储利率路径与长端美债收益率。CPI 超预期上行往往引发"
            "「CPI 之夜」式高久期科技股杀估值与波动率飙升。"
        ),
    },
    {
        "id": "us_nfp",
        "name": "美国非农新增就业",
        "region": "US",
        "category": "就业",
        "unit": "千人",
        "source_name": "U.S. Bureau of Labor Statistics (FRED PAYEMS)",
        "source_url": "https://fred.stlouisfed.org/series/PAYEMS",
        "fred_series": "PAYEMS",
        "fred_units": "chg",
        "impact_summary": (
            "衡量美国劳动力市场景气的核心高频指标。新增就业过热推迟降息预期；"
            "骤降则加剧衰退担忧并波及企业 IT 与消费电子资本开支。"
        ),
    },
    {
        "id": "us_unemployment",
        "name": "美国失业率",
        "region": "US",
        "category": "就业",
        "unit": "%",
        "source_name": "U.S. Bureau of Labor Statistics (FRED UNRATE)",
        "source_url": "https://fred.stlouisfed.org/series/UNRATE",
        "fred_series": "UNRATE",
        "fred_units": "lin",
        "impact_summary": (
            "监测美国经济软着陆与萨姆规则风险的关键指标。温和抬升为宽松留出空间，"
            "快速攀升则触发周期敏感与高贝塔科技板块避险抛售。"
        ),
    },
    {
        "id": "us_10y",
        "name": "美国 10 年期国债收益率",
        "region": "US",
        "category": "利率",
        "unit": "%",
        "source_name": "Yahoo Finance (^TNX)",
        "source_url": "https://finance.yahoo.com/quote/%5ETNX",
        "yahoo_symbol": "^TNX",
        "impact_summary": (
            "权益资产 DCF 估值的核心分母。10Y 收益率急升对 AI 算力、云软件与半导体设备"
            "等长久期成长股估值冲击最为显著。"
        ),
    },
    {
        "id": "us_3m",
        "name": "美国 13 周国债收益率",
        "region": "US",
        "category": "利率",
        "unit": "%",
        "source_name": "Yahoo Finance (^IRX)",
        "source_url": "https://finance.yahoo.com/quote/%5EIRX",
        "yahoo_symbol": "^IRX",
        "impact_summary": (
            "紧贴美联储短期政策利率预期，与 10Y 收益率构成的 10Y−3M 利差是经典的经济衰退先行指标。"
        ),
    },
    {
        "id": "hk_hibor_1m",
        "name": "香港 1M HIBOR",
        "region": "HK",
        "category": "流动性",
        "unit": "%",
        "source_name": "香港金融管理局 (HKMA Open API)",
        "source_url": "https://apidocs.hkma.gov.hk/",
        "hkma_key": "hk_hibor_1m",
        "impact_summary": (
            "港元拆息与按揭利率定价核心，在联系汇率制下紧密跟随美元流动性，"
            "反映香港与亚太离岸融资松紧度。"
        ),
    },
    {
        "id": "hk_hibor_3m",
        "name": "香港 3M HIBOR",
        "region": "HK",
        "category": "流动性",
        "unit": "%",
        "source_name": "香港金融管理局 (HKMA Open API)",
        "source_url": "https://apidocs.hkma.gov.hk/",
        "hkma_key": "hk_hibor_3m",
        "impact_summary": (
            "香港银行同业 3 个月拆借利率基准，决定企业票据与贸易融资成本，"
            "并与美元利率利差共同牵动跨境资金流。"
        ),
    },
    {
        "id": "cn_cpi",
        "name": "中国 CPI 同比",
        "region": "CN",
        "category": "通胀",
        "unit": "%",
        "source_name": "国家统计局 (AKShare)",
        "source_url": "https://www.stats.gov.cn/",
        "ak_kind": "cn_cpi",
        "impact_summary": (
            "反映中国内需修复与消费物价弹性。CPI 温和回升提振消费电子及大中华区终端需求预期，"
            "偏弱则强化稳增长与逆周期政策发力预期。"
        ),
    },
    {
        "id": "cn_lpr_1y",
        "name": "中国 1 年期 LPR",
        "region": "CN",
        "category": "利率",
        "unit": "%",
        "source_name": "中国人民银行 / 全国银行间同业拆借中心 (AKShare)",
        "source_url": "https://www.pbc.gov.cn/",
        "ak_kind": "cn_lpr_1y",
        "impact_summary": (
            "中国企业中短期贷款定价基准。1Y LPR 下调降低实体融资成本，"
            "有利于制造业与半导体设备供应链资本开支预期改善。"
        ),
    },
    {
        "id": "cn_lpr_5y",
        "name": "中国 5 年期 LPR",
        "region": "CN",
        "category": "利率",
        "unit": "%",
        "source_name": "中国人民银行 / 全国银行间同业拆借中心 (AKShare)",
        "source_url": "https://www.pbc.gov.cn/",
        "ak_kind": "cn_lpr_5y",
        "impact_summary": (
            "中国中长期贷款与居民房贷基准利率。下调有助于缓释居民偿债负担、"
            "提振大中华区消费电子与上游晶圆代工及存储芯片需求景气。"
        ),
    },
]

_SPEC_BY_ID: dict[str, dict[str, Any]] = {s["id"]: s for s in _INDICATOR_SPECS}

# ───────────────────────── 缓存管理 ─────────────────────────
_overview_cache: tuple[float, dict[str, Any]] | None = None
_loop_locks: dict[int, asyncio.Lock] = {}


def _get_lock() -> asyncio.Lock:
    loop_id = id(asyncio.get_running_loop())
    lock = _loop_locks.get(loop_id)
    if lock is None:
        lock = asyncio.Lock()
        _loop_locks[loop_id] = lock
    return lock


def clear_macro_cache() -> None:
    """清空宏观概览内存缓存（便于强制刷新或单测隔离）。"""
    global _overview_cache
    _overview_cache = None


# ───────────────────────── 纯函数解析与变换 ─────────────────────────
def _to_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, (int, float)):
        f = float(val)
        return f if math.isfinite(f) else None
    text = str(val).strip().rstrip("%").replace(",", "")
    if not text or text in {".", "-", "--", "N/A", "nan", "NaN", "None"}:
        return None
    try:
        f = float(text)
        return f if math.isfinite(f) else None
    except ValueError:
        return None


def _normalize_date(raw: Any) -> str | None:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        return raw.date().isoformat()
    if isinstance(raw, date):
        return raw.isoformat()
    text = str(raw).strip()
    if not text:
        return None
    cleaned = (
        text.replace("/", "-")
        .replace("年", "-")
        .replace("月份", "")
        .replace("月", "-")
        .replace("日", "")
        .strip("-")
    )
    parts = [p for p in cleaned.split("-") if p]
    if len(parts) == 2 and parts[0].isdigit() and parts[1].isdigit():
        return f"{int(parts[0]):04d}-{int(parts[1]):02d}-01"
    if len(parts) >= 3 and parts[0].isdigit() and parts[1].isdigit():
        day_part = parts[2][:2]
        if day_part.isdigit():
            return f"{int(parts[0]):04d}-{int(parts[1]):02d}-{int(day_part):02d}"
    if len(text) >= 10 and text[4] == "-" and text[7] == "-":
        return text[:10]
    return None


def _prev_calendar_month(yr: int, mo: int) -> tuple[int, int]:
    return (yr - 1, 12) if mo == 1 else (yr, mo - 1)


def transform_fred_series(
    points: list[dict[str, Any]], units: str = "lin"
) -> list[dict[str, Any]]:
    """对按日期升序的 FRED 原始观测序列执行严格日历对齐的单位变换（纯函数）。

    - lin: 保持原值
    - chg: 严格匹配相邻自然月 (yr, mo-1) 的差值（缺月时跳过，绝不把多月差值伪装成单月变动）
    - pc1: 严格匹配同月前一年 (yr-1, mo) 的同比增长率 %（前一年同月缺失如停摆空窗期时跳过，
           绝不退回 idx-12 导致错月计算）
    """
    dedup: dict[str, float] = {}
    for p in points:
        d = _normalize_date(p.get("date"))
        v = _to_float(p.get("value"))
        if d is not None and v is not None:
            dedup[d] = v

    ordered = sorted(dedup.items(), key=lambda kv: kv[0])
    mode = (units or "lin").lower()
    if mode == "lin":
        return [{"date": d, "value": round(v, 4)} for d, v in ordered]

    by_ym: dict[tuple[int, int], float] = {
        (int(d[:4]), int(d[5:7])): v for d, v in ordered
    }

    if mode == "chg":
        out: list[dict[str, Any]] = []
        for d, v in ordered:
            prev_val = by_ym.get(_prev_calendar_month(int(d[:4]), int(d[5:7])))
            if prev_val is not None:
                out.append({"date": d, "value": round(v - prev_val, 3)})
        return out

    if mode == "pc1":
        out_pc1: list[dict[str, Any]] = []
        for d, v in ordered:
            prev = by_ym.get((int(d[:4]) - 1, int(d[5:7])))
            if prev is not None and prev != 0:
                pct = (v / prev - 1.0) * 100.0
                out_pc1.append({"date": d, "value": round(pct, 2)})
        return out_pc1

    raise ValueError(f"不支持的 FRED units 变换模式: {units}")


def parse_fred_observations(
    payload: dict[str, Any], *, apply_units: str = "lin"
) -> list[dict[str, Any]]:
    """解析 FRED observations JSON（自动跳过 '.' 缺失值，按日期升序，可选执行单位变换）。"""
    observations = payload.get("observations") if isinstance(payload, dict) else None
    if not isinstance(observations, list):
        return []
    raw_points: list[dict[str, Any]] = []
    for obs in observations:
        if not isinstance(obs, dict):
            continue
        d = _normalize_date(obs.get("date"))
        v = _to_float(obs.get("value"))
        if d is not None and v is not None:
            raw_points.append({"date": d, "value": v})
    return transform_fred_series(raw_points, units=apply_units)


def parse_fred_csv(csv_text: str, *, apply_units: str = "lin") -> list[dict[str, Any]]:
    """解析 FRED 官方公开 CSV（fredgraph.csv，免 Key，自动跳过缺失空值并按需换算口径）。"""
    if not csv_text or not csv_text.strip():
        return []
    reader = csv.reader(io.StringIO(csv_text))
    raw_points: list[dict[str, Any]] = []
    for idx, row in enumerate(reader):
        if len(row) < 2:
            continue
        if idx == 0 and not row[0][:4].isdigit():
            continue
        d = _normalize_date(row[0])
        v = _to_float(row[1])
        if d is not None and v is not None:
            raw_points.append({"date": d, "value": v})
    return transform_fred_series(raw_points, units=apply_units)


def derive_fomc_timeline(
    dfedtaru_points: list[dict[str, Any]],
    *,
    since: str = "2022-01-01",
) -> list[dict[str, Any]]:
    """直接从真实 FRED DFEDTARU 序列派生 FOMC 加息/降息时间轴（不手写虚构日期与利率）。"""
    ordered = sorted(
        (
            (d, v)
            for p in dfedtaru_points
            if (d := _normalize_date(p.get("date"))) is not None
            and (v := _to_float(p.get("value"))) is not None
        ),
        key=lambda kv: kv[0],
    )
    if len(ordered) < 2:
        return []

    steps: list[dict[str, Any]] = []
    prev_val = ordered[0][1]
    for d, v in ordered[1:]:
        diff = round(v - prev_val, 4)
        if abs(diff) >= 0.005 and d >= since:
            bps = int(round(diff * 100))
            action = "hike" if bps > 0 else "cut"
            verb = "加息" if bps > 0 else "降息"
            steps.append(
                {
                    "date": d,
                    "action": action,
                    "bps": bps,
                    "rate_after": round(v, 2),
                    "summary": (
                        f"FRED DFEDTARU 联邦基金利率目标上限{verb} {abs(bps)}bp "
                        f"至 {v:.2f}%（前值 {prev_val:.2f}%）"
                    ),
                }
            )
        prev_val = v
    return steps


def parse_hkma_hibor(payload: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    """解析香港金管局 HKMA Open API 银行同业流动资金 JSON（纯函数，防御性兼容多字段别名）。"""
    result = payload.get("result") if isinstance(payload, dict) else None
    records = result.get("records") if isinstance(result, dict) else None
    if not isinstance(records, list):
        return {"hk_hibor_1m": [], "hk_hibor_3m": [], "hk_hibor_overnight": []}

    field_aliases: dict[str, tuple[str, ...]] = {
        "hk_hibor_1m": ("hibor_fixing_1m", "ir_1m_hibor", "ir_1m", "hibor_1m"),
        "hk_hibor_3m": ("hibor_fixing_3m", "ir_3m_hibor", "ir_3m", "hibor_3m"),
        "hk_hibor_overnight": (
            "hibor_overnight",
            "ir_overnight_hibor",
            "ir_overnight",
            "hibor_fixing_on",
        ),
    }
    buckets: dict[str, dict[str, float]] = {k: {} for k in field_aliases}

    for rec in records:
        if not isinstance(rec, dict):
            continue
        d = _normalize_date(
            rec.get("end_of_date") or rec.get("end_of_day") or rec.get("date")
        )
        if d is None:
            continue
        for key, aliases in field_aliases.items():
            for col in aliases:
                if col in rec:
                    val = _to_float(rec.get(col))
                    if val is not None:
                        buckets[key][d] = round(val, 4)
                        break

    return {
        key: [{"date": d, "value": v} for d, v in sorted(series.items())]
        for key, series in buckets.items()
    }


# ───────────────────────── 在线数据源拉取器 ─────────────────────────
async def fetch_fred_series(
    series_id: str,
    *,
    units: str = "lin",
    limit: int = 24,
    timeout: float = 10.0,
) -> list[dict[str, Any]]:
    """拉取美联储 FRED 官方序列：有 FRED_API_KEY 时走 JSON API，否则走官方公开 CSV（免 Key）。"""
    sid = (series_id or "").strip().upper()
    if not sid:
        return []

    api_key = os.environ.get("FRED_API_KEY", "").strip()
    if api_key:
        params: dict[str, str | int] = {
            "series_id": sid,
            "api_key": api_key,
            "file_type": "json",
            "sort_order": "desc",
            "limit": 2000 if sid == "DFEDTARU" else max(limit, 36),
            "units": units,
        }
        try:
            async with httpx.AsyncClient(timeout=timeout) as client:
                resp = await client.get(FRED_OBSERVATIONS_URL, params=params)
            if resp.status_code == 200:
                pts = parse_fred_observations(resp.json(), apply_units="lin")
                if pts:
                    return pts
        except Exception:
            pass

    # 官方公开 CSV 端点（圣路易斯联储直供，免 API Key）
    try:
        async with httpx.AsyncClient(timeout=timeout, follow_redirects=True) as client:
            resp = await client.get(FRED_PUBLIC_CSV_URL, params={"id": sid})
        if resp.status_code != 200:
            return []
        return parse_fred_csv(resp.text, apply_units=units)
    except Exception:
        return []


async def fetch_yahoo_yield_series(
    symbol: str, *, days: int = 90, timeout: float = 8.0
) -> list[dict[str, Any]]:
    """通过 Data/providers/yahoo_us.py::fetch_daily_bars 拉取美债收益率历史序列。"""
    today = datetime.now(SHANGHAI).date()
    start = today - timedelta(days=days)
    try:
        bars = await fetch_daily_bars(symbol, start, today, timeout=timeout)
    except Exception:
        return []
    points: list[dict[str, Any]] = []
    for bar in bars:
        d = _normalize_date(bar.get("date"))
        v = _to_float(bar.get("close"))
        if d is None or v is None:
            continue
        # 防御性处理 Yahoo 偶发 10x 报价（如 42.5 代表 4.25%）
        normalized = v / 10.0 if v > 25.0 else v
        points.append({"date": d, "value": round(normalized, 3)})
    return points[-HISTORY_TAIL_POINTS:]


async def fetch_hkma_hibor(timeout: float = 8.0) -> dict[str, list[dict[str, Any]]]:
    """实时拉取香港金管局 HKMA Open API 的 1M / 3M HIBOR 序列（免费免 Key）。

    同时请求每日流动资金统计（含最新日频 1M HIBOR）与银行同业拆息定盘（含 1M/3M 全期限），
    按日期合并，任一接口失败不影响另一接口返回。
    """
    merged: dict[str, dict[str, float]] = {
        "hk_hibor_1m": {},
        "hk_hibor_3m": {},
        "hk_hibor_overnight": {},
    }
    async with httpx.AsyncClient(timeout=timeout, follow_redirects=True) as client:
        resps = await asyncio.gather(
            client.get(HKMA_HIBOR_FIXING_URL),
            client.get(HKMA_HIBOR_URL),
            return_exceptions=True,
        )
    for resp in resps:
        if not isinstance(resp, httpx.Response) or resp.status_code != 200:
            continue
        try:
            parsed = parse_hkma_hibor(resp.json())
        except Exception:
            continue
        for key, pts in parsed.items():
            for pt in pts:
                merged[key][pt["date"]] = pt["value"]
    return {
        key: [{"date": d, "value": v} for d, v in sorted(series.items())]
        for key, series in merged.items()
        if series
    }


def _extract_dataframe_series(
    df: Any,
    date_candidates: tuple[str, ...],
    value_candidates: tuple[str, ...],
    *,
    tail_n: int = 24,
) -> list[dict[str, Any]]:
    """防御性解析 AKShare 返回的 DataFrame 为升序 [{date, value}]。"""
    if df is None or not hasattr(df, "columns") or getattr(df, "empty", True):
        return []
    cols = [str(c) for c in df.columns]
    date_col = next((c for c in date_candidates if c in cols), None)
    val_col = next((c for c in value_candidates if c in cols), None)
    if date_col is None or val_col is None:
        return []

    dedup: dict[str, float] = {}
    for _, row in df.iterrows():
        d = _normalize_date(row.get(date_col))
        v = _to_float(row.get(val_col))
        if d is not None and v is not None:
            dedup[d] = round(v, 3)
    ordered = [{"date": d, "value": v} for d, v in sorted(dedup.items())]
    return ordered[-tail_n:]


async def fetch_cn_macro_akshare(
    timeout: float = 8.0,
) -> dict[str, list[dict[str, Any]]]:
    """可选通过 ak_isolated.ak_call 拉取中国 CPI 与 LPR；超时或异常时返回空字典（不伪造兜底值）。"""
    out: dict[str, list[dict[str, Any]]] = {}
    try:
        cpi_df = await ak_call("macro_china_cpi_yearly", timeout=timeout)
        cpi_pts = _extract_dataframe_series(
            cpi_df,
            date_candidates=("日期", "月份", "发布日期", "date"),
            value_candidates=("今值", "全国-同比增长", "同比增长", "value"),
        )
        if cpi_pts:
            out["cn_cpi"] = cpi_pts
    except Exception:
        pass

    try:
        lpr_df = await ak_call("macro_china_lpr", timeout=timeout)
        lpr_1y = _extract_dataframe_series(
            lpr_df,
            date_candidates=("TRADE_DATE", "日期", "date"),
            value_candidates=("LPR1Y", "1年期", "LPR_1Y"),
        )
        lpr_5y = _extract_dataframe_series(
            lpr_df,
            date_candidates=("TRADE_DATE", "日期", "date"),
            value_candidates=("LPR5Y", "5年期", "LPR_5Y"),
        )
        if lpr_1y:
            out["cn_lpr_1y"] = lpr_1y
        if lpr_5y:
            out["cn_lpr_5y"] = lpr_5y
    except Exception:
        pass

    return out


# ───────────────────────── 持仓传导影响匹配 ─────────────────────────
_SENSITIVITY_ORDER = {"高": 0, "中": 1, "低": 2}

_SECTOR_RULES: dict[str, dict[str, tuple[str, str]]] = {
    "us_rate": {
        "Semiconductors": (
            "高",
            "高估值 AI 芯片与算力板块对联邦基金利率和贴现率高度敏感",
        ),
        "Cloud & Software": (
            "高",
            "长久期 SaaS/云现金流估值受政策利率路径直接压制或提振",
        ),
        "Internet & AI": ("高", "AI 资本开支回报与广告估值倍数随美元利率波动显著"),
        "Semicap Equipment": ("高", "晶圆厂资本开支融资成本对美元政策利率敏感"),
        "Consumer Tech": ("中", "消费硬件估值与居民消费信贷成本受美国利率环境传导"),
        "Foundry": ("中", "全球美元定价晶圆代工估值与下游扩产节奏受利率影响"),
        "Memory": ("中", "存储芯片周期与资本密集型扩产受融资利率牵动"),
    },
    "us_cpi": {
        "Semiconductors": (
            "高",
            "通胀超预期直接推高美债收益率，触发科技算力板块估值重定价",
        ),
        "Cloud & Software": (
            "高",
            "CPI 上行延后降息预期，对高倍数软件资产估值构成压力",
        ),
        "Internet & AI": ("高", "通胀黏性影响广告主预算及高估值互联网成长股折现率"),
        "Consumer Tech": (
            "高",
            "物价压力与美联储紧缩预期双向影响终端消费电子需求与估值",
        ),
        "Semicap Equipment": (
            "中",
            "上游设备交付与下游晶圆厂投资预期受宏观通胀周期传导",
        ),
        "Foundry": ("中", "终端芯片需求预期与估值分母同步受美国通胀数据扰动"),
        "Memory": ("中", "消费及服务器需求预期随通胀与利率再定价波动"),
    },
    "us_10y": {
        "Semiconductors": (
            "高",
            "10Y 美债为权益 DCF 定价核心分母，收益率急升压制芯片估值",
        ),
        "Cloud & Software": (
            "高",
            "长久期云软件自由现金流贴现对 10Y 收益率变动极为敏感",
        ),
        "Internet & AI": ("高", "长端无风险利率变动直接牵动大型 AI 平台估值中枢"),
        "Semicap Equipment": ("高", "半导体设备属高久期资本品，对 10Y 利率波动敏感"),
        "Foundry": ("中", "跨国代工龙头外资估值定价紧密锚定 10 年期美债收益率"),
        "Consumer Tech": (
            "中",
            "大型消费科技股息/回购吸引力与 10Y 美债收益率存在比价效应",
        ),
        "Memory": ("中", "长端利率上行抬高行业资金成本并压制周期股风险偏好"),
    },
    "us_3m": {
        "Semiconductors": ("中", "短端利率与 10Y−3M 曲线形态影响科技成长板块风险偏好"),
        "Cloud & Software": (
            "中",
            "短端无风险收益抬升分流权益流动性，压制中小盘与软件估值",
        ),
        "Internet & AI": ("中", "短端利率预期变化牵动美股流动性与对冲资金成本"),
        "Consumer Tech": ("中", "短端货币市场利率影响企业现金回报与消费信贷利率"),
        "Semicap Equipment": ("低", "曲线倒挂信号通过下游资本开支预期向设备端滞后传导"),
        "Foundry": ("低", "短端美元资金利率间接影响亚太科技板块跨境资金流"),
        "Memory": ("低", "短端流动性变化通过库存融资周期间接影响存储板块"),
    },
    "us_nfp": {
        "Consumer Tech": ("高", "非农就业冷暖直接决定居民收入预期与消费电子终端景气"),
        "Cloud & Software": ("高", "就业与企业扩张节奏直接关联 SaaS 席位与企业云支出"),
        "Internet & AI": ("高", "宏观就业韧性支撑数字广告投放与商业化需求"),
        "Semiconductors": (
            "中",
            "过热引发鹰派加息定价、骤冷则引发衰退与算力资本开支担忧",
        ),
        "Foundry": ("中", "全球终端电子需求预期随美国就业与消费景气度联动"),
        "Memory": ("中", "PC/手机终端需求与服务器采购周期对宏观就业变化敏感"),
        "Semicap Equipment": ("低", "通过下游晶圆厂产能利用率中长期传导至设备订单"),
    },
    "us_unemployment": {
        "Consumer Tech": ("高", "失业率快速上行触发消费电子换机需求放缓担忧"),
        "Internet & AI": ("高", "劳动力市场走弱直接影响广告主投放与消费互联网活跃度"),
        "Cloud & Software": ("中", "企业裁员周期与 IT 预算收缩滞后传导至云软件增速"),
        "Semiconductors": ("中", "触发萨姆规则衰退担忧时高贝塔半导体板块回撤风险放大"),
        "Foundry": ("中", "下游终端需求预期走弱可能压低晶圆代工稼动率预期"),
        "Memory": ("中", "存储价格高度顺周期，衰退担忧易压制现货报价预期"),
        "Semicap Equipment": ("低", "宏观失业率变化经由晶圆厂资本开支预算滞后传导"),
    },
    "hk_hibor_1m": {
        "Foundry": (
            "高",
            "亚太离岸流动性与港元拆息联动外资对台积电等亚洲芯片龙头风险偏好",
        ),
        "Consumer Tech": (
            "中",
            "港元与美元短端流动性影响大中华区渠道融资及亚太权益资金流",
        ),
        "Semiconductors": ("中", "亚洲交易时段美元/港元资金面波动传导至全球科技链情绪"),
        "Memory": ("中", "离岸流动性松紧影响亚太半导体供应链估值与风险偏好"),
        "Semicap Equipment": ("低", "通过亚太晶圆厂区域资金环境产生间接情绪联动"),
    },
    "hk_hibor_3m": {
        "Foundry": (
            "高",
            "3M HIBOR 反映香港及亚太中期融资成本，直接牵动区域半导体外资配置",
        ),
        "Consumer Tech": ("中", "中期资金成本影响香港与大中华区高端消费电子终端需求"),
        "Semiconductors": ("中", "港美利差变化影响跨市场套息资金与科技板块流动性"),
        "Memory": ("中", "亚太供应链企业季度流动资金成本与 3M 拆息密切相关"),
        "Semicap Equipment": ("低", "间接反映亚太科技资本市场风险偏好与估值折价水平"),
    },
    "cn_cpi": {
        "Consumer Tech": (
            "高",
            "中国消费物价与内需弹性直接关联大中华区智能手机及硬件销量",
        ),
        "Foundry": ("高", "中国终端电子与汽车芯片需求复苏直接提振晶圆代工产能利用率"),
        "Semicap Equipment": (
            "高",
            "中国区晶圆厂成熟制程扩产节奏对设备厂商营收占比显著",
        ),
        "Memory": ("中", "中国手机与数据中心需求修复直接支撑 DRAM/NAND 周期景气"),
        "Semiconductors": (
            "中",
            "中国区数据中心与终端芯片需求波动对海外芯片龙头营收有传导",
        ),
    },
    "cn_lpr_1y": {
        "Semicap Equipment": (
            "高",
            "1Y LPR 下调降低中国晶圆厂与制造业融资成本，利好设备资本开支",
        ),
        "Consumer Tech": ("高", "信贷宽松与促销政策共振改善中国消费电子终端需求"),
        "Foundry": ("中", "中国下游芯片设计企业融资成本下降有助于订单回暖"),
        "Memory": ("中", "国内服务器与终端厂商补库意愿随短期融资利率下行改善"),
        "Semiconductors": ("中", "大中华区产业链流动性改善间接支撑全球半导体景气度"),
    },
    "cn_lpr_5y": {
        "Consumer Tech": (
            "高",
            "5Y LPR 下调缓释居民房贷压力，释放中高端消费电子购买力",
        ),
        "Foundry": ("中", "居民与企业中长期信心修复带动大中华区消费芯片出货回暖"),
        "Semicap Equipment": ("中", "中长期项目贷款成本下行利好半导体晶圆厂重资产扩产"),
        "Memory": ("中", "地产与大宗消费企稳改善手机及 PC 终端存储需求预期"),
        "Semiconductors": ("低", "通过中国区宏观内需预期向全球半导体板块间接传导"),
    },
}


def match_indicator_holdings(
    indicator_id: str,
    portfolios: list[Portfolio] | None = None,
    *,
    portfolios_path: Path = DEFAULT_PORTFOLIOS_PATH,
) -> list[dict[str, Any]]:
    """根据 config/portfolios.yaml 动态匹配单个宏观指标关联的组合持仓与传导敏感度。"""
    if portfolios is None:
        try:
            portfolios = load_portfolios(portfolios_path)
        except Exception:
            return []

    rules = _SECTOR_RULES.get(indicator_id, {})
    spec = _SPEC_BY_ID.get(indicator_id, {})
    region = str(spec.get("region", "US"))
    default_note = (
        f"受 {region} 宏观{spec.get('category', '指标')}变动经估值与需求渠道间接传导"
    )

    matched: list[dict[str, Any]] = []
    for pf in portfolios:
        for h in pf.holdings:
            rule = rules.get(h.sector)
            if rule is None:
                if rules and h.sector:
                    continue
                sensitivity, note = "低", default_note
            else:
                sensitivity, note = rule
            matched.append(
                {
                    "symbol": h.symbol,
                    "name": h.name,
                    "portfolio_name": pf.name,
                    "weight": round(float(h.weight), 4),
                    "sensitivity": sensitivity,
                    "note": note,
                }
            )

    matched.sort(
        key=lambda item: (
            _SENSITIVITY_ORDER.get(item["sensitivity"], 9),
            -float(item["weight"]),
            item["symbol"],
        )
    )
    return matched


# ───────────────────────── 宏观日历与倒计时 ─────────────────────────
def _parse_release_datetime(item: dict[str, Any]) -> datetime | None:
    raw = item.get("release_time_bj")
    if raw:
        try:
            dt = datetime.fromisoformat(str(raw))
            return dt if dt.tzinfo is not None else dt.replace(tzinfo=SHANGHAI)
        except ValueError:
            pass
    rdate = _normalize_date(item.get("release_date"))
    if rdate:
        try:
            d = date.fromisoformat(rdate)
            return datetime(d.year, d.month, d.day, 20, 30, tzinfo=SHANGHAI)
        except ValueError:
            return None
    return None


def _format_countdown(days_left: int, hours_left: int) -> str:
    if days_left <= 0 and hours_left <= 0:
        return "不足 1 小时"
    if days_left <= 0:
        return f"{hours_left} 小时后"
    if hours_left <= 0:
        return f"{days_left} 天后"
    return f"{days_left} 天 {hours_left} 小时后"


def build_macro_calendar(
    *,
    now: datetime | None = None,
    calendar_path: Path = DEFAULT_CALENDAR_PATH,
    upcoming_limit: int = 8,
    recent_limit: int = 6,
) -> dict[str, Any]:
    """根据 config/macro_calendar.yaml 动态计算未来宏观事件倒计时及近期已公布事件。"""
    ref_now = now or datetime.now(SHANGHAI)
    if ref_now.tzinfo is None:
        ref_now = ref_now.replace(tzinfo=SHANGHAI)
    else:
        ref_now = ref_now.astimezone(SHANGHAI)

    try:
        items = load_macro_calendar(calendar_path)
    except Exception:
        items = []

    upcoming: list[tuple[datetime, dict[str, Any]]] = []
    recent: list[tuple[datetime, dict[str, Any]]] = []

    for item in items:
        release_dt = _parse_release_datetime(item)
        if release_dt is None:
            continue
        release_dt_bj = release_dt.astimezone(SHANGHAI)
        delta_seconds = int((release_dt_bj - ref_now).total_seconds())
        is_upcoming = delta_seconds > 0

        if is_upcoming:
            days_left = delta_seconds // 86_400
            hours_left = (delta_seconds % 86_400) // 3_600
            countdown_label = _format_countdown(days_left, hours_left)
        else:
            days_left = 0
            hours_left = 0
            countdown_label = "已公布"

        entry: dict[str, Any] = {
            "macro_id": str(item.get("macro_id", "")),
            "category": str(item.get("category", "MACRO")).upper(),
            "title": str(item.get("title", "")),
            "release_date": str(item.get("release_date", ""))[:10],
            "release_time_bj": release_dt_bj.isoformat(timespec="seconds"),
            "status": "upcoming" if is_upcoming else "released",
            "days_left": days_left,
            "hours_left": hours_left,
            "countdown_label": countdown_label,
            "previous": item.get("previous"),
            "forecast": item.get("forecast"),
            "actual": None if is_upcoming else item.get("actual"),
            "unit": str(item.get("unit", "")),
            "related_symbols": [
                str(s).upper() for s in (item.get("related_symbols") or [])
            ],
            "affected_sectors": list(item.get("affected_sectors") or []),
            "source_name": str(item.get("source_name", "")),
            "source_url": str(item.get("source_url", "")),
        }

        if is_upcoming:
            upcoming.append((release_dt_bj, entry))
        else:
            recent.append((release_dt_bj, entry))

    upcoming.sort(key=lambda pair: pair[0])
    recent.sort(key=lambda pair: pair[0], reverse=True)

    upcoming_list = [e for _, e in upcoming[:upcoming_limit]]
    recent_list = [e for _, e in recent[:recent_limit]]

    return {
        "as_of": ref_now.isoformat(timespec="seconds"),
        "next_release": upcoming_list[0] if upcoming_list else None,
        "upcoming_releases": upcoming_list,
        "recent_releases": recent_list,
    }


# ───────────────────────── 指标构建与总览聚合 ─────────────────────────
def _build_indicator(
    spec: dict[str, Any],
    live_history: list[dict[str, Any]] | None,
    portfolios: list[Portfolio],
) -> dict[str, Any]:
    """根据真实数据源序列构建指标；拉取失败时诚实标记 unavailable，不填虚假数值。"""
    holdings = match_indicator_holdings(spec["id"], portfolios)
    if not live_history:
        return {
            "id": spec["id"],
            "name": spec["name"],
            "region": spec["region"],
            "category": spec["category"],
            "available": False,
            "status": "unavailable",
            "value": None,
            "previous": None,
            "change": None,
            "unit": spec["unit"],
            "as_of": None,
            "live": False,
            "error": "数据源暂不可用",
            "source_name": spec["source_name"],
            "source_url": spec["source_url"],
            "history": [],
            "impact_summary": spec["impact_summary"],
            "affected_holdings": holdings,
        }

    history = [dict(p) for p in live_history[-HISTORY_TAIL_POINTS:]]
    latest = history[-1]
    prev_point = history[-2] if len(history) >= 2 else None
    value = round(float(latest["value"]), 4)
    previous = round(float(prev_point["value"]), 4) if prev_point is not None else None
    change = round(value - previous, 4) if previous is not None else None

    return {
        "id": spec["id"],
        "name": spec["name"],
        "region": spec["region"],
        "category": spec["category"],
        "available": True,
        "status": "live",
        "value": value,
        "previous": previous,
        "change": change,
        "unit": spec["unit"],
        "as_of": str(latest["date"]),
        "live": True,
        "error": None,
        "source_name": spec["source_name"],
        "source_url": spec["source_url"],
        "history": history,
        "impact_summary": spec["impact_summary"],
        "affected_holdings": holdings,
    }


def _compute_yield_spread(
    indicators: list[dict[str, Any]],
) -> dict[str, Any] | None:
    """仅当 10Y 与 3M 收益率均有真实数据时计算利差，否则返回 None。"""
    by_id = {ind["id"]: ind for ind in indicators}
    val_10y = (by_id.get("us_10y") or {}).get("value")
    val_3m = (by_id.get("us_3m") or {}).get("value")
    if val_10y is None or val_3m is None:
        return None
    us_10y = float(val_10y)
    us_3m = float(val_3m)
    spread = round(us_10y - us_3m, 3)
    inverted = spread < 0
    return {
        "spread": spread,
        "bps": round(spread * 100.0, 1),
        "us_10y": us_10y,
        "us_3m": us_3m,
        "unit": "%",
        "inverted": inverted,
        "status_label": "曲线倒挂（衰退预警）" if inverted else "正常斜率",
    }


async def _fetch_all_live_series() -> dict[str, list[dict[str, Any]]]:
    """并发拉取所有外部真实宏观数据源，任意单源超时/失败自动隔离返回空。"""
    fred_specs = [s for s in _INDICATOR_SPECS if "fred_series" in s]
    yahoo_specs = [s for s in _INDICATOR_SPECS if "yahoo_symbol" in s]

    tasks: list[Any] = [
        *(
            fetch_fred_series(s["fred_series"], units=s.get("fred_units", "lin"))
            for s in fred_specs
        ),
        *(fetch_yahoo_yield_series(s["yahoo_symbol"]) for s in yahoo_specs),
        fetch_hkma_hibor(),
        fetch_cn_macro_akshare(),
    ]
    results = await asyncio.gather(*tasks, return_exceptions=True)

    live_map: dict[str, list[dict[str, Any]]] = {}
    idx = 0

    for s in fred_specs:
        res = results[idx]
        idx += 1
        if isinstance(res, list) and res:
            live_map[s["id"]] = res

    for s in yahoo_specs:
        res = results[idx]
        idx += 1
        if isinstance(res, list) and res:
            live_map[s["id"]] = res

    hkma_res = results[idx]
    idx += 1
    if isinstance(hkma_res, dict):
        for key in ("hk_hibor_1m", "hk_hibor_3m"):
            pts = hkma_res.get(key)
            if isinstance(pts, list) and pts:
                live_map[key] = pts

    cn_res = results[idx]
    if isinstance(cn_res, dict):
        for key in ("cn_cpi", "cn_lpr_1y", "cn_lpr_5y"):
            pts = cn_res.get(key)
            if isinstance(pts, list) and pts:
                live_map[key] = pts

    return live_map


async def get_macro_overview(force_refresh: bool = False) -> dict[str, Any]:
    """获取宏观监测完整概览（含 5 分钟内存 TTL 缓存与诚实逐源容错降级）。"""
    global _overview_cache
    now_mono = time.monotonic()
    if (
        not force_refresh
        and _overview_cache is not None
        and (now_mono - _overview_cache[0]) < CACHE_TTL_SECONDS
    ):
        return _overview_cache[1]

    async with _get_lock():
        now_mono = time.monotonic()
        if (
            not force_refresh
            and _overview_cache is not None
            and (now_mono - _overview_cache[0]) < CACHE_TTL_SECONDS
        ):
            return _overview_cache[1]

        try:
            portfolios = load_portfolios(DEFAULT_PORTFOLIOS_PATH)
        except Exception:
            portfolios = []

        live_map = await _fetch_all_live_series()
        indicators = [
            _build_indicator(spec, live_map.get(spec["id"]), portfolios)
            for spec in _INDICATOR_SPECS
        ]

        calendar = build_macro_calendar()
        live_count = sum(1 for ind in indicators if ind["live"])
        rate_timeline = derive_fomc_timeline(live_map.get("us_rate") or [])

        overview: dict[str, Any] = {
            "updated_at": datetime.now(SHANGHAI).isoformat(timespec="seconds"),
            "live_count": live_count,
            "total_count": len(indicators),
            "yield_spread_10y_3m": _compute_yield_spread(indicators),
            "indicators": indicators,
            "upcoming_releases": calendar["upcoming_releases"],
            "recent_releases": calendar["recent_releases"],
            "rate_timeline": rate_timeline,
        }
        _overview_cache = (time.monotonic(), overview)
        return overview


async def get_macro_series(
    indicator_id: str, force_refresh: bool = False
) -> dict[str, Any] | None:
    """获取单个宏观指标详情（含完整历史与持仓传导）；未知 ID 返回 None。"""
    if indicator_id not in _SPEC_BY_ID:
        return None
    overview = await get_macro_overview(force_refresh=force_refresh)
    for item in overview["indicators"]:
        if item["id"] == indicator_id:
            return item
    return None
