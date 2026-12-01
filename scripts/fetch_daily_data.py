#!/usr/bin/env python3
"""
S&P 500 상위 종목 + 나스닥 100 전체 구성종목의 실제 일별 종가·시가총액 수집 스크립트
- 출처: Yahoo Finance (yfinance)
- 개선 사항:
  1) 청크 분할 다운로드(45개씩) 및 누락 종목 자동 재시도로 가격 누락 방지
  2) 발행주식수 조회 시 Yahoo 속도 제한(429)이 걸려도 종목을 누락시키지 않고
     기준 발행주식수(fallback_shares_b)로 자동 보완하여 나스닥 100 전 종목 유지
"""

import argparse
import csv
import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone

try:
    import pandas as pd
    import yfinance as yf
except ImportError:
    print("필수 패키지가 없습니다. 아래 명령어로 설치한 뒤 다시 실행해 주세요:")
    print("  pip install yfinance pandas")
    sys.exit(1)


# 형식: (표시 티커, Yahoo 티커, 기업명, inSP500, inNDX, 섹터, 기준 발행주식수[십억주])
UNIVERSE = [
    ('AAPL', 'AAPL', 'Apple', 1, 1, 'Technology', 14.522526),
    ('NVDA', 'NVDA', 'NVIDIA', 1, 1, 'Technology', 24.130788),
    ('MSFT', 'MSFT', 'Microsoft', 1, 1, 'Technology', 7.425879),
    ('GOOGL', 'GOOGL', 'Alphabet', 1, 1, 'Communication Services', 12.285694),
    ('AMZN', 'AMZN', 'Amazon.com', 1, 1, 'Consumer Discretionary', 10.823565),
    ('SPCX', 'SPCX', 'Space Exploration Technologies', 0, 1, 'Industrials', 13.551271),
    ('META', 'META', 'Meta Platforms', 1, 1, 'Communication Services', 2.556907),
    ('AVGO', 'AVGO', 'Broadcom', 1, 1, 'Technology', 4.787534),
    ('TSLA', 'TSLA', 'Tesla', 1, 1, 'Consumer Discretionary', 3.941695),
    ('LLY', 'LLY', 'Eli Lilly & Co', 1, 0, 'Healthcare', 0.892396),
    ('BRK/B', 'BRK-B', 'Berkshire Hathaway', 1, 0, 'Financials', 2.139986),
    ('WMT', 'WMT', 'Walmart', 1, 1, 'Consumer Staples', 7.933753),
    ('JPM', 'JPM', 'JPMorgan Chase & Co', 1, 0, 'Financials', 2.655557),
    ('AMD', 'AMD', 'Advanced Micro Devices', 1, 1, 'Technology', 1.640083),
    ('MU', 'MU', 'Micron Technology', 1, 1, 'Technology', 1.131418),
    ('V', 'V', 'VISA', 1, 0, 'Financials', 1.865805),
    ('JNJ', 'JNJ', 'Johnson & Johnson', 1, 0, 'Healthcare', 2.407309),
    ('XOM', 'XOM', 'Exxon Mobil', 1, 0, 'Energy', 4.079201),
    ('ASML', 'ASML', 'ASML Holding', 0, 1, 'Technology', 0.385418),
    ('MA', 'MA', 'Mastercard', 1, 0, 'Financials', 0.871183),
    ('ABBV', 'ABBV', 'AbbVie', 1, 0, 'Healthcare', 1.767612),
    ('COST', 'COST', 'Costco Wholesale', 1, 1, 'Consumer Staples', 0.443129),
    ('KO', 'KO', 'Coca-Cola Company', 1, 0, 'Consumer Staples', 4.301677),
    ('CVX', 'CVX', 'Chevron', 1, 0, 'Energy', 1.951231),
    ('PLTR', 'PLTR', 'Palantir Technologies', 1, 1, 'Technology', 2.409513),
    ('PG', 'PG', 'Procter & Gamble', 1, 0, 'Consumer Staples', 2.317766),
    ('CSCO', 'CSCO', 'Cisco Systems', 1, 1, 'Technology', 3.942631),
    ('ORCL', 'ORCL', 'Oracle', 1, 0, '미분류', 3.117696),
    ('MRK', 'MRK', 'Merck & Co', 1, 0, 'Healthcare', 2.465273),
    ('UNH', 'UNH', 'UnitedHealth Group', 1, 0, 'Healthcare', 0.89602),
    ('HD', 'HD', 'Home Depot', 1, 0, 'Consumer Discretionary', 0.99768),
    ('BAC', 'BAC', 'Bank of America', 1, 0, '미분류', 6.899565),
    ('GE', 'GE', 'General Electric', 1, 0, '미분류', 1.03755),
    ('INTC', 'INTC', 'Intel', 1, 1, 'Technology', 5.314921),
    ('PM', 'PM', 'Philip Morris International', 1, 0, 'Consumer Staples', 1.558616),
    ('AMAT', 'AMAT', 'Applied Materials', 1, 1, 'Technology', 0.793595),
    ('MS', 'MS', 'Morgan Stanley', 1, 0, 'Financials', 1.563038),
    ('LRCX', 'LRCX', 'Lam Research', 1, 1, 'Technology', 1.251435),
    ('CAT', 'CAT', 'Caterpillar', 1, 0, 'Industrials', 0.457591),
    ('PANW', 'PANW', 'Palo Alto Networks', 1, 1, 'Technology', 0.818451),
    ('TXN', 'TXN', 'Texas Instruments', 1, 1, 'Technology', 0.914232),
    ('TMO', 'TMO', 'Thermo Fisher Scientific', 1, 0, 'Healthcare', 0.370518),
    ('RTX', 'RTX', 'Raytheon Technologies', 1, 0, 'Industrials', 1.34943),
    ('NFLX', 'NFLX', 'Netflix', 1, 1, 'Communication Services', 4.10593),
    ('GS', 'GS', 'Goldman Sachs Group', 1, 0, 'Financials', 0.288436),
    ('WFC', 'WFC', 'Wells Fargo & Co', 1, 0, 'Financials', 3.001871),
    ('AMGN', 'AMGN', 'Amgen', 1, 1, 'Healthcare', 0.540918),
    ('LIN', 'LIN', 'Linde', 1, 1, 'Materials', 0.459083),
    ('ANET', 'ANET', 'Arista Networks', 1, 0, 'Technology', 1.263381),
    ('CRWD', 'CRWD', 'CrowdStrike Holdings', 1, 1, 'Technology', 1.023931),
    ('IBM', 'IBM', 'International Business Machines', 1, 0, 'Technology', 0.945115),
    ('DELL', 'DELL', 'Dell Technologies', 1, 0, 'Technology', 0.635799),
    ('GEV', 'GEV', 'GE Vernova', 1, 0, '미분류', 0.264678),
    ('AXP', 'AXP', 'American Express', 1, 0, '미분류', 0.670561),
    ('GILD', 'GILD', 'Gilead Sciences', 1, 1, 'Healthcare', 1.240314),
    ('DIS', 'DIS', 'Walt Disney Company', 1, 0, 'Communication Services', 1.726685),
    ('C', 'C', 'Citigroup', 1, 0, 'Financials', 1.655243),
    ('APH', 'APH', 'Amphenol', 1, 0, '미분류', 2.469218),
    ('MCD', 'MCD', "McDonald's", 1, 0, 'Consumer Discretionary', 0.70577),
    ('KLAC', 'KLAC', 'KLA', 1, 1, 'Technology', 1.302932),
    ('ARM', 'ARM', 'Arm Holdings', 0, 1, 'Technology', 1.070026),
    ('PEP', 'PEP', 'PepsiCo', 1, 1, 'Consumer Staples', 1.362701),
    ('ABT', 'ABT', 'Abbott Laboratories', 1, 0, 'Healthcare', 1.731928),
    ('ADI', 'ADI', 'Analog Devices', 1, 1, 'Technology', 0.484557),
    ('VZ', 'VZ', 'Verizon Communications', 1, 0, 'Communication Services', 4.144066),
    ('SHOP', 'SHOP', 'Shopify', 0, 1, '미분류', 1.286533),
    ('BLK', 'BLK', 'BlackRock', 1, 0, 'Financials', 0.154425),
    ('DE', 'DE', 'Deere & Company', 1, 0, 'Industrials', 0.26963),
    ('QCOM', 'QCOM', 'QUALCOMM', 1, 1, 'Technology', 1.069991),
    ('NEE', 'NEE', 'NextEra Energy', 1, 0, 'Utilities', 2.097261),
    ('WELL', 'WELL', 'Welltower', 1, 0, 'Real Estate', 0.733616),
    ('TMUS', 'TMUS', 'T-Mobile US', 1, 1, 'Communication Services', 1.059284),
    ('CRM', 'CRM', 'Salesforce', 1, 0, 'Technology', 0.822987),
    ('UNP', 'UNP', 'Union Pacific', 1, 0, 'Industrials', 0.594074),
    ('PFE', 'PFE', 'Pfizer', 1, 0, 'Healthcare', 5.699726),
    ('DHR', 'DHR', 'Danaher', 1, 0, 'Healthcare', 0.702985),
    ('ISRG', 'ISRG', 'Intuitive Surgical', 1, 1, 'Healthcare', 0.353278),
    ('SCHW', 'SCHW', 'Charles Schwab Corp', 1, 0, 'Financials', 1.729292),
    ('COP', 'COP', 'ConocoPhillips', 1, 0, '미분류', 1.182305),
    ('TJX', 'TJX', 'TJX Companies', 1, 0, 'Consumer Discretionary', 1.099942),
    ('ACN', 'ACN', 'Accenture', 1, 0, 'Technology', 0.59073),
    ('T', 'T', 'AT&T', 1, 0, 'Communication Services', 6.736359),
    ('UBER', 'UBER', 'Uber Technologies', 1, 0, 'Technology', 2.041883),
    ('VRTX', 'VRTX', 'Vertex Pharmaceuticals', 1, 1, 'Healthcare', 0.25354),
    ('ETN', 'ETN', 'Eaton', 1, 0, '미분류', 0.38849),
    ('MRVL', 'MRVL', 'Marvell Technology', 1, 1, 'Technology', 0.899774),
    ('CB', 'CB', 'Chubb', 1, 0, 'Financials', 0.382067),
    ('BA', 'BA', 'Boeing Company', 1, 0, '미분류', 0.792447),
    ('SPGI', 'SPGI', 'S&P Global', 1, 0, 'Financials', 0.289909),
    ('LMT', 'LMT', 'Lockheed Martin', 1, 0, 'Industrials', 0.231008),
    ('APP', 'APP', 'AppLovin', 1, 1, 'Communication Services', 0.331318),
    ('PGR', 'PGR', 'Progressive', 1, 0, 'Financials', 0.579378),
    ('MDT', 'MDT', 'Medtronic', 1, 0, 'Healthcare', 1.279113),
    ('LOW', 'LOW', "Lowe's Companies", 1, 0, 'Consumer Discretionary', 0.561051),
    ('NEM', 'NEM', 'Newmont', 1, 0, 'Materials', 1.039156),
    ('BMY', 'BMY', 'Bristol-Myers Squibb', 1, 0, 'Healthcare', 2.043926),
    ('SNDK', 'SNDK', 'SanDisk', 1, 1, 'Technology', 0.142295),
    ('MO', 'MO', 'Altria Group', 1, 0, 'Consumer Staples', 1.663325),
    ('SBUX', 'SBUX', 'Starbucks', 1, 1, 'Consumer Discretionary', 1.140141),
    ('PLD', 'PLD', 'Prologis', 1, 0, 'Real Estate', 0.950521),
    ('SYK', 'SYK', 'Stryker', 1, 0, 'Healthcare', 0.380686),
    ('MCK', 'MCK', 'McKesson', 1, 0, 'Healthcare', 0.115459),
    ('BKNG', 'BKNG', 'Booking Holdings', 1, 1, 'Consumer Discretionary', 0.743714),
    ('PH', 'PH', 'Parker-Hannifin', 1, 0, 'Industrials', 0.1261),
    ('COF', 'COF', 'Capital One Financial', 1, 0, '미분류', 0.601521),
    ('ADP', 'ADP', 'Automatic Data Processing', 1, 1, 'Technology', 0.394763),
    ('STX', 'STX', 'Seagate Technology Holdings', 1, 1, 'Technology', 0.229561),
    ('PDD', 'PDD', 'Pinduoduo', 0, 1, 'Consumer Discretionary', 1.423353),
    ('ABNB', 'ABNB', 'Airbnb', 1, 1, 'Consumer Discretionary', 0.587558),
    ('CVS', 'CVS', 'CVS Health', 1, 0, 'Healthcare', 1.279381),
    ('CME', 'CME', 'CME Group', 1, 0, '미분류', 0.357919),
    ('SO', 'SO', 'Southern Company', 1, 0, 'Utilities', 1.164155),
    ('WDC', 'WDC', 'Western Digital', 1, 1, 'Technology', 0.374318),
    ('MAR', 'MAR', 'Marriott International', 1, 1, 'Consumer Discretionary', 0.257505),
    ('MRNA', 'MRNA', 'Moderna', 1, 1, 'Healthcare', 0.399219),
    ('NOW', 'NOW', 'ServiceNow', 1, 0, '미분류', 1.037855),
    ('MPC', 'MPC', 'Marathon Petroleum', 1, 0, 'Energy', 0.272282),
    ('HCA', 'HCA', 'HCA Healthcare', 1, 0, 'Healthcare', 0.208885),
    ('EQIX', 'EQIX', 'Equinix', 1, 0, '미분류', 0.098992),
    ('BNY', 'BK', 'Bank of New York Mellon', 1, 0, 'Financials', 0.672906),
    ('GLW', 'GLW', 'Corning', 1, 0, '미분류', 0.861394),
    ('DUK', 'DUK', 'Duke Energy', 1, 0, 'Utilities', 0.779747),
    ('VLO', 'VLO', 'Valero Energy', 1, 0, 'Energy', 0.278876),
    ('BX', 'BX', 'Blackstone', 1, 0, 'Financials', 0.79971),
    ('PSX', 'PSX', 'Phillips 66', 1, 0, 'Energy', 0.390064),
    ('CEG', 'CEG', 'Constellation Energy', 1, 1, 'Utilities', 0.354318),
    ('REGN', 'REGN', 'Regeneron Pharmaceuticals', 1, 1, 'Healthcare', 0.103451),
    ('CSX', 'CSX', 'CSX', 1, 1, 'Industrials', 1.843414),
    ('ADBE', 'ADBE', 'Adobe', 1, 1, 'Technology', 0.389208),
    ('CDNS', 'CDNS', 'Cadence Design Systems', 1, 1, 'Technology', 0.274367),
    ('INTU', 'INTU', 'Intuit', 1, 1, 'Technology', 0.267239),
    ('FTNT', 'FTNT', 'Fortinet', 1, 1, 'Technology', 0.734644),
    ('CTAS', 'CTAS', 'Cintas', 1, 1, 'Industrials', 0.397079),
    ('MNST', 'MNST', 'Monster Beverage', 1, 1, 'Consumer Staples', 1.957212),
    ('SNPS', 'SNPS', 'Synopsys', 1, 1, 'Technology', 0.191637),
    ('CMCSA', 'CMCSA', 'Comcast', 1, 1, 'Communication Services', 3.551152),
    ('MDLZ', 'MDLZ', 'Mondelez International', 1, 1, 'Consumer Staples', 1.265895),
    ('DASH', 'DASH', 'DoorDash', 1, 1, 'Consumer Discretionary', 0.435985),
    ('ROST', 'ROST', 'Ross Stores', 1, 1, 'Consumer Discretionary', 0.319439),
    ('MELI', 'MELI', 'MercadoLibre', 0, 1, 'Consumer Discretionary', 0.0507),
    ('HON', 'HON', 'Honeywell International', 1, 1, 'Industrials', 0.316961),
    ('ORLY', 'ORLY', "O'Reilly Automotive", 1, 1, 'Consumer Discretionary', 0.802103),
    ('AEP', 'AEP', 'American Electric Power', 1, 1, 'Utilities', 0.544523),
    ('MPWR', 'MPWR', 'Monolithic Power Systems', 1, 1, 'Technology', 0.048767),
    ('NXPI', 'NXPI', 'NXP Semiconductors', 1, 1, 'Technology', 0.252036),
    ('DDOG', 'DDOG', 'Datadog', 1, 1, 'Technology', 0.361063),
    ('FAST', 'FAST', 'Fastenal Company', 1, 1, '미분류', 1.147338),
    ('PCAR', 'PCAR', 'PACCAR', 1, 1, 'Industrials', 0.526525),
    ('IDXX', 'IDXX', 'IDEXX Laboratories', 1, 1, 'Healthcare', 0.078789),
    ('ADSK', 'ADSK', 'Autodesk', 1, 1, 'Technology', 0.209001),
    ('LITE', 'LITE', 'Lumentum Holdings', 1, 1, 'Technology', 0.090678),
    ('HONA', 'HONA', 'Honeywell Aerospace', 1, 1, 'Industrials', 0.317032),
    ('CCEP', 'CCEP', 'Coca-Cola Europacific Partners', 0, 1, 'Consumer Staples', 0.43867),
    ('XEL', 'XEL', 'Xcel Energy', 1, 1, 'Utilities', 0.641823),
    ('MSTR', 'MSTR', 'MicroStrategy', 0, 1, 'Technology', 0.423306),
    ('KDP', 'KDP', 'Keurig Dr Pepper', 1, 1, 'Consumer Staples', 1.360808),
    ('FANG', 'FANG', 'Diamondback Energy', 1, 1, '미분류', 0.279144),
    ('PYPL', 'PYPL', 'PayPal Holdings', 1, 1, 'Financials', 0.830612),
    ('BKR', 'BKR', 'Baker Hughes Company', 1, 1, 'Energy', 0.99309),
    ('EXC', 'EXC', 'Exelon', 1, 1, '미분류', 1.034702),
    ('ROP', 'ROP', 'Roper Technologies', 1, 1, 'Technology', 0.099029),
    ('TRI', 'TRI', 'Thomson Reuters', 0, 1, 'Industrials', 0.433435),
    ('WDAY', 'WDAY', 'Workday', 1, 1, 'Technology', 0.241023),
    ('FER', 'FER', 'Ferrovial S.E.', 0, 1, 'Industrials', 0.718596),
    ('TTWO', 'TTWO', 'Take-Two Interactive', 1, 1, 'Communication Services', 0.186999),
    ('PAYX', 'PAYX', 'Paychex', 1, 1, 'Technology', 0.355993),
    ('RKLB', 'RKLB', 'Rocket Lab USA', 0, 1, 'Industrials', 0.639349),
    ('TER', 'TER', 'Teradyne', 1, 1, 'Technology', 0.156114),
    ('GEHC', 'GEHC', 'GE HealthCare Technologies', 1, 1, 'Healthcare', 0.452122),
    ('ALAB', 'ALAB', 'Astera Labs', 0, 1, 'Technology', 0.174791),
    ('NBIS', 'NBIS', 'Nebius Group', 0, 1, 'Communication Services', 0.271872),
    ('ODFL', 'ODFL', 'Old Dominion Freight Line', 1, 1, 'Industrials', 0.206059),
    ('MCHP', 'MCHP', 'Microchip Technology', 1, 1, 'Technology', 0.544159),
    ('CPRT', 'CPRT', 'Copart', 1, 1, 'Industrials', 0.926339),
    ('DXCM', 'DXCM', 'DexCom', 1, 1, '미분류', 0.372998),
    ('CRWV', 'CRWV', 'CoreWeave', 0, 1, '미분류', 0.551456),
    ('AXON', 'AXON', 'Axon Enterprise', 1, 1, 'Industrials', 0.081446),
    ('ALNY', 'ALNY', 'Alnylam Pharmaceuticals', 0, 1, 'Healthcare', 0.133958),
]


def download_close_prices(yf_symbols, start_date, end_exclusive, chunk_size=45):
    """Yahoo Finance 속도 제한 및 대량 요청 누락을 방지하기 위해 청크 단위로 종가를 수집합니다."""
    frames = []
    for i in range(0, len(yf_symbols), chunk_size):
        chunk = yf_symbols[i : i + chunk_size]
        print(f"  - 가격 청크 다운로드: {i + 1}~{min(i + chunk_size, len(yf_symbols))} / {len(yf_symbols)}")
        try:
            data = yf.download(
                tickers=chunk,
                start=start_date,
                end=end_exclusive,
                auto_adjust=False,
                progress=False,
                threads=True,
            )
            if not data.empty and "Close" in data:
                c = data["Close"]
                if isinstance(c, pd.Series):
                    c = c.to_frame(name=chunk[0])
                c.index = pd.to_datetime(c.index).tz_localize(None).normalize()
                frames.append(c)
        except Exception as e:
            print(f"    (경고) 청크 다운로드 오류: {e}")
        time.sleep(0.8)

    if not frames:
        return pd.DataFrame()

    close_df = pd.concat(frames, axis=1)
    close_df = close_df.loc[:, ~close_df.columns.duplicated()].sort_index()

    # 누락되거나 전부 NaN인 종목 1회 개별 재시도
    missing = [s for s in yf_symbols if s not in close_df.columns or close_df[s].dropna().empty]
    if missing:
        print(f"  - 누락 종목 {len(missing)}개 개별 재시도 중...")
        for sym in missing:
            try:
                hist = yf.Ticker(sym).history(start=start_date, end=end_exclusive, auto_adjust=False)
                if hist is not None and not hist.empty and "Close" in hist:
                    ser = hist["Close"].copy()
                    ser.index = pd.to_datetime(ser.index).tz_localize(None).normalize()
                    close_df[sym] = ser
            except Exception:
                pass
            time.sleep(0.25)

    return close_df.sort_index()


def fetch_shares_series(yf_symbol: str, start_date: str):
    """종목의 일별 발행주식수(우선) 또는 최신 발행주식수를 조회합니다."""
    time.sleep(0.15)
    ticker = yf.Ticker(yf_symbol)
    try:
        shares_hist = ticker.get_shares_full(start=start_date)
        if shares_hist is not None and len(shares_hist) > 0:
            s = shares_hist.copy()
            s.index = pd.to_datetime(s.index).tz_localize(None).normalize()
            s = s.groupby(level=0).last().sort_index()
            s = s[s > 0]
            if len(s) > 0:
                return yf_symbol, s, None
    except Exception:
        pass

    try:
        fi = ticker.fast_info
        sh = fi.get("shares") if hasattr(fi, "get") else getattr(fi, "shares", None)
        if sh and sh > 0:
            return yf_symbol, None, float(sh)
    except Exception:
        pass

    return yf_symbol, None, None


def main():
    parser = argparse.ArgumentParser(
        description="S&P 500 상위 + 나스닥 100 일별 실제 종가·시가총액 수집기"
    )
    parser.add_argument(
        "--start",
        default="2026-09-01",
        help="수집 시작일 (YYYY-MM-DD, 기본값: 2026-09-01)",
    )
    parser.add_argument(
        "--end",
        default=datetime.now().strftime("%Y-%m-%d"),
        help="수집 종료일 (YYYY-MM-DD, 기본값: 오늘)",
    )
    parser.add_argument(
        "--output",
        default="data/marketcap_daily.json",
        help="저장할 JSON 또는 CSV 파일 경로 (기본값: data/marketcap_daily.json)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=4,
        help="발행주식수 병렬 조회 스레드 수 (기본값: 4)",
    )
    args = parser.parse_args()

    end_dt = datetime.strptime(args.end, "%Y-%m-%d") + timedelta(days=1)
    end_exclusive = end_dt.strftime("%Y-%m-%d")

    yf_symbols = [u[1] for u in UNIVERSE]
    print(f"[1/3] 총 {len(yf_symbols)}개 종목 일별 종가 다운로드 중 ({args.start} ~ {args.end})...")
    close_df = download_close_prices(yf_symbols, args.start, end_exclusive)

    if close_df.empty:
        print("오류: 가격 데이터를 가져오지 못했습니다.")
        sys.exit(1)

    print(f"[2/3] 발행주식수 조회 중 (스레드 {args.workers}개, 제한 시 기준 주식수 자동 보완)...")
    shares_series_map = {}
    shares_scalar_map = {}
    done_count = 0

    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(fetch_shares_series, sym, args.start): sym for sym in yf_symbols}
        for fut in as_completed(futures):
            sym, s_hist, s_scalar = fut.result()
            if s_hist is not None:
                shares_series_map[sym] = s_hist
            elif s_scalar is not None:
                shares_scalar_map[sym] = s_scalar
            done_count += 1
            if done_count % 30 == 0 or done_count == len(yf_symbols):
                print(f"  - 진행률: {done_count}/{len(yf_symbols)}")

    print(f"[3/3] 데이터 병합 및 저장 중 -> {args.output}")
    rows = []
    skipped = []
    fallback_used = []

    for disp_ticker, yf_sym, name, in_sp500, in_ndx, sector, fallback_shares_b in UNIVERSE:
        if yf_sym not in close_df.columns:
            skipped.append(disp_ticker)
            continue

        prices = close_df[yf_sym].dropna()
        if prices.empty:
            skipped.append(disp_ticker)
            continue

        s_hist = shares_series_map.get(yf_sym)
        s_scalar = shares_scalar_map.get(yf_sym)

        if s_hist is not None:
            aligned_shares = s_hist.reindex(prices.index, method="ffill").bfill()
        elif s_scalar is not None:
            aligned_shares = pd.Series(s_scalar, index=prices.index)
        elif fallback_shares_b > 0:
            aligned_shares = pd.Series(fallback_shares_b * 1e9, index=prices.index)
            fallback_used.append(disp_ticker)
        else:
            skipped.append(disp_ticker)
            continue

        pct_changes = prices.pct_change() * 100.0
        clean_name = name.replace(",", "")
        clean_sector = sector.replace(",", "")

        for dt, price in prices.items():
            sh = aligned_shares.loc[dt]
            if pd.isna(price) or pd.isna(sh) or price <= 0 or sh <= 0:
                continue
            cap_b = round((float(price) * float(sh)) / 1e9, 2)
            chg = pct_changes.loc[dt]
            chg_val = 0.0 if pd.isna(chg) else round(float(chg), 2)
            rows.append([
                dt.strftime("%Y-%m-%d"),
                disp_ticker,
                clean_name,
                in_sp500,
                in_ndx,
                cap_b,
                round(float(price), 2),
                chg_val,
                clean_sector,
            ])

    out_dir = os.path.dirname(args.output)
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)

    if args.output.lower().endswith(".json"):
        records = [
            {
                "date": r[0],
                "ticker": r[1],
                "name": r[2],
                "inSP500": r[3],
                "inNDX": r[4],
                "marketCapB": r[5],
                "price": r[6],
                "changePct": r[7],
                "sector": r[8],
            }
            for r in rows
        ]
        if os.path.exists(args.output):
            try:
                old_payload = json.load(open(args.output, encoding="utf-8"))
                old_records = old_payload.get("records", []) if isinstance(old_payload, dict) else []
                new_keys = {(rec["date"], rec["ticker"]) for rec in records}
                merged = [rec for rec in old_records if (rec.get("date"), rec.get("ticker")) not in new_keys]
                records = merged + records
                records.sort(key=lambda x: (x["date"], -float(x["marketCapB"])))
            except Exception:
                pass

        kst = timezone(timedelta(hours=9))
        payload = {
            "updatedAt": datetime.now(kst).strftime("%Y-%m-%d %H:%M KST"),
            "source": "Yahoo Finance (yfinance)",
            "records": records,
        }
        with open(args.output, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, separators=(",", ":"))
    else:
        with open(args.output, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow([
                "date", "ticker", "name", "inSP500", "inNDX",
                "marketCapB", "price", "changePct", "sector"
            ])
            writer.writerows(rows)

    unique_dates = sorted({r[0] for r in rows})
    latest_d = unique_dates[-1] if unique_dates else "-"
    latest_rows = [r for r in rows if r[0] == latest_d]
    ndx_cnt = sum(1 for r in latest_rows if r[4] == 1)
    sp_cnt = sum(1 for r in latest_rows if r[3] == 1)

    print("\n완료!")
    print(f"  - 저장 파일: {args.output}")
    print(f"  - 총 레코드: {len(rows):,}건 ({len(unique_dates)}개 거래일: {unique_dates[0]} ~ {latest_d})")
    print(f"  - 최신일({latest_d}) 수집 종목 수: S&P 500 {sp_cnt}개 / 나스닥 100 {ndx_cnt}개")
    if fallback_used:
        print(f"  - 기준 발행주식수 보완({len(fallback_used)}개): {', '.join(fallback_used[:15])}{' ...' if len(fallback_used) > 15 else ''}")
    if skipped:
        print(f"  - 가격 미조회 종목({len(skipped)}개): {', '.join(skipped)}")


if __name__ == "__main__":
    main()