#!/usr/bin/env python3
"""
S&P 500 상위 종목 + 나스닥 100 전체 구성종목의 실제 일별 종가·시가총액 수집 스크립트
- 출처: Yahoo Finance (yfinance)
- 출력: us_marketcap_daily.csv (HTML 대시보드 'CSV/JSON 가져오기'와 100% 호환)

[설치 방법]
  pip install yfinance pandas

[실행 방법]
  python fetch_us_marketcap_daily.py
  # 기간/파일명 지정 예시:
  python fetch_us_marketcap_daily.py --start 2026-09-01 --end 2026-12-01 --output us_marketcap_daily.csv
"""

import argparse
import csv
import json
import os
import sys
from datetime import timezone
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta

try:
    import pandas as pd
    import yfinance as yf
except ImportError:
    print("필수 패키지가 없습니다. 아래 명령어로 설치한 뒤 다시 실행해 주세요:")
    print("  pip install yfinance pandas")
    sys.exit(1)


# S&P 500 상위 약 140개 + 나스닥 100 전체 구성종목
# 형식: (표시 티커, Yahoo 티커, 기업명, inSP500, inNDX, 섹터)
UNIVERSE = [
    ("AAPL", "AAPL", "Apple", 1, 1, "Technology"),
    ("NVDA", "NVDA", "NVIDIA", 1, 1, "Technology"),
    ("MSFT", "MSFT", "Microsoft", 1, 1, "Technology"),
    ("GOOGL", "GOOGL", "Alphabet", 1, 1, "Communication Services"),
    ("AMZN", "AMZN", "Amazon.com", 1, 1, "Consumer Discretionary"),
    ("META", "META", "Meta Platforms", 1, 1, "Communication Services"),
    ("AVGO", "AVGO", "Broadcom", 1, 1, "Technology"),
    ("TSLA", "TSLA", "Tesla", 1, 1, "Consumer Discretionary"),
    ("LLY", "LLY", "Eli Lilly & Co", 1, 0, "Healthcare"),
    ("BRK/B", "BRK-B", "Berkshire Hathaway", 1, 0, "Financials"),
    ("WMT", "WMT", "Walmart", 1, 1, "Consumer Staples"),
    ("JPM", "JPM", "JPMorgan Chase & Co", 1, 0, "Financials"),
    ("AMD", "AMD", "Advanced Micro Devices", 1, 1, "Technology"),
    ("MU", "MU", "Micron Technology", 1, 1, "Technology"),
    ("V", "V", "VISA", 1, 0, "Financials"),
    ("JNJ", "JNJ", "Johnson & Johnson", 1, 0, "Healthcare"),
    ("XOM", "XOM", "Exxon Mobil", 1, 0, "Energy"),
    ("ASML", "ASML", "ASML Holding", 0, 1, "Technology"),
    ("MA", "MA", "Mastercard", 1, 0, "Financials"),
    ("ABBV", "ABBV", "AbbVie", 1, 0, "Healthcare"),
    ("COST", "COST", "Costco Wholesale", 1, 1, "Consumer Staples"),
    ("KO", "KO", "Coca-Cola Company", 1, 0, "Consumer Staples"),
    ("CVX", "CVX", "Chevron", 1, 0, "Energy"),
    ("PLTR", "PLTR", "Palantir Technologies", 1, 1, "Technology"),
    ("PG", "PG", "Procter & Gamble", 1, 0, "Consumer Staples"),
    ("CSCO", "CSCO", "Cisco Systems", 1, 1, "Technology"),
    ("ORCL", "ORCL", "Oracle", 1, 0, "Technology"),
    ("MRK", "MRK", "Merck & Co", 1, 0, "Healthcare"),
    ("UNH", "UNH", "UnitedHealth Group", 1, 0, "Healthcare"),
    ("HD", "HD", "Home Depot", 1, 0, "Consumer Discretionary"),
    ("BAC", "BAC", "Bank of America", 1, 0, "Financials"),
    ("GE", "GE", "GE Aerospace", 1, 0, "Industrials"),
    ("INTC", "INTC", "Intel", 1, 1, "Technology"),
    ("PM", "PM", "Philip Morris International", 1, 0, "Consumer Staples"),
    ("AMAT", "AMAT", "Applied Materials", 1, 1, "Technology"),
    ("MS", "MS", "Morgan Stanley", 1, 0, "Financials"),
    ("LRCX", "LRCX", "Lam Research", 1, 1, "Technology"),
    ("CAT", "CAT", "Caterpillar", 1, 0, "Industrials"),
    ("PANW", "PANW", "Palo Alto Networks", 1, 1, "Technology"),
    ("TXN", "TXN", "Texas Instruments", 1, 1, "Technology"),
    ("TMO", "TMO", "Thermo Fisher Scientific", 1, 0, "Healthcare"),
    ("RTX", "RTX", "RTX Corporation", 1, 0, "Industrials"),
    ("NFLX", "NFLX", "Netflix", 1, 1, "Communication Services"),
    ("GS", "GS", "Goldman Sachs Group", 1, 0, "Financials"),
    ("WFC", "WFC", "Wells Fargo & Co", 1, 0, "Financials"),
    ("AMGN", "AMGN", "Amgen", 1, 1, "Healthcare"),
    ("LIN", "LIN", "Linde", 1, 1, "Materials"),
    ("ANET", "ANET", "Arista Networks", 1, 0, "Technology"),
    ("CRWD", "CRWD", "CrowdStrike Holdings", 1, 1, "Technology"),
    ("IBM", "IBM", "International Business Machines", 1, 0, "Technology"),
    ("DELL", "DELL", "Dell Technologies", 1, 0, "Technology"),
    ("GEV", "GEV", "GE Vernova", 1, 0, "Industrials"),
    ("AXP", "AXP", "American Express", 1, 0, "Financials"),
    ("GILD", "GILD", "Gilead Sciences", 1, 1, "Healthcare"),
    ("DIS", "DIS", "Walt Disney Company", 1, 0, "Communication Services"),
    ("C", "C", "Citigroup", 1, 0, "Financials"),
    ("APH", "APH", "Amphenol", 1, 0, "Technology"),
    ("MCD", "MCD", "McDonald's", 1, 0, "Consumer Discretionary"),
    ("KLAC", "KLAC", "KLA Corporation", 1, 1, "Technology"),
    ("ARM", "ARM", "Arm Holdings", 0, 1, "Technology"),
    ("PEP", "PEP", "PepsiCo", 1, 1, "Consumer Staples"),
    ("ABT", "ABT", "Abbott Laboratories", 1, 0, "Healthcare"),
    ("ADI", "ADI", "Analog Devices", 1, 1, "Technology"),
    ("VZ", "VZ", "Verizon Communications", 1, 0, "Communication Services"),
    ("SHOP", "SHOP", "Shopify", 0, 1, "Technology"),
    ("BLK", "BLK", "BlackRock", 1, 0, "Financials"),
    ("DE", "DE", "Deere & Company", 1, 0, "Industrials"),
    ("QCOM", "QCOM", "QUALCOMM", 1, 1, "Technology"),
    ("NEE", "NEE", "NextEra Energy", 1, 0, "Utilities"),
    ("WELL", "WELL", "Welltower", 1, 0, "Real Estate"),
    ("TMUS", "TMUS", "T-Mobile US", 1, 1, "Communication Services"),
    ("CRM", "CRM", "Salesforce", 1, 0, "Technology"),
    ("UNP", "UNP", "Union Pacific", 1, 0, "Industrials"),
    ("PFE", "PFE", "Pfizer", 1, 0, "Healthcare"),
    ("DHR", "DHR", "Danaher", 1, 0, "Healthcare"),
    ("ISRG", "ISRG", "Intuitive Surgical", 1, 1, "Healthcare"),
    ("SCHW", "SCHW", "Charles Schwab Corp", 1, 0, "Financials"),
    ("COP", "COP", "ConocoPhillips", 1, 0, "Energy"),
    ("TJX", "TJX", "TJX Companies", 1, 0, "Consumer Discretionary"),
    ("ACN", "ACN", "Accenture", 1, 0, "Technology"),
    ("T", "T", "AT&T", 1, 0, "Communication Services"),
    ("UBER", "UBER", "Uber Technologies", 1, 0, "Technology"),
    ("VRTX", "VRTX", "Vertex Pharmaceuticals", 1, 1, "Healthcare"),
    ("ETN", "ETN", "Eaton", 1, 0, "Industrials"),
    ("MRVL", "MRVL", "Marvell Technology", 1, 1, "Technology"),
    ("CB", "CB", "Chubb", 1, 0, "Financials"),
    ("BA", "BA", "Boeing Company", 1, 0, "Industrials"),
    ("SPGI", "SPGI", "S&P Global", 1, 0, "Financials"),
    ("LMT", "LMT", "Lockheed Martin", 1, 0, "Industrials"),
    ("APP", "APP", "AppLovin", 1, 1, "Communication Services"),
    ("PGR", "PGR", "Progressive", 1, 0, "Financials"),
    ("MDT", "MDT", "Medtronic", 1, 0, "Healthcare"),
    ("LOW", "LOW", "Lowe's Companies", 1, 0, "Consumer Discretionary"),
    ("NEM", "NEM", "Newmont", 1, 0, "Materials"),
    ("BMY", "BMY", "Bristol-Myers Squibb", 1, 0, "Healthcare"),
    ("SNDK", "SNDK", "SanDisk", 1, 1, "Technology"),
    ("MO", "MO", "Altria Group", 1, 0, "Consumer Staples"),
    ("SBUX", "SBUX", "Starbucks", 1, 1, "Consumer Discretionary"),
    ("PLD", "PLD", "Prologis", 1, 0, "Real Estate"),
    ("SYK", "SYK", "Stryker", 1, 0, "Healthcare"),
    ("MCK", "MCK", "McKesson", 1, 0, "Healthcare"),
    ("BKNG", "BKNG", "Booking Holdings", 1, 1, "Consumer Discretionary"),
    ("PH", "PH", "Parker-Hannifin", 1, 0, "Industrials"),
    ("COF", "COF", "Capital One Financial", 1, 0, "Financials"),
    ("ADP", "ADP", "Automatic Data Processing", 1, 1, "Technology"),
    ("STX", "STX", "Seagate Technology Holdings", 1, 1, "Technology"),
    ("PDD", "PDD", "Pinduoduo", 0, 1, "Consumer Discretionary"),
    ("ABNB", "ABNB", "Airbnb", 1, 1, "Consumer Discretionary"),
    ("CVS", "CVS", "CVS Health", 1, 0, "Healthcare"),
    ("CME", "CME", "CME Group", 1, 0, "Financials"),
    ("SO", "SO", "Southern Company", 1, 0, "Utilities"),
    ("WDC", "WDC", "Western Digital", 1, 1, "Technology"),
    ("MAR", "MAR", "Marriott International", 1, 1, "Consumer Discretionary"),
    ("MRNA", "MRNA", "Moderna", 1, 1, "Healthcare"),
    ("NOW", "NOW", "ServiceNow", 1, 0, "Technology"),
    ("MPC", "MPC", "Marathon Petroleum", 1, 0, "Energy"),
    ("HCA", "HCA", "HCA Healthcare", 1, 0, "Healthcare"),
    ("EQIX", "EQIX", "Equinix", 1, 0, "Real Estate"),
    ("BK", "BK", "Bank of New York Mellon", 1, 0, "Financials"),
    ("GLW", "GLW", "Corning", 1, 0, "Technology"),
    ("DUK", "DUK", "Duke Energy", 1, 0, "Utilities"),
    ("VLO", "VLO", "Valero Energy", 1, 0, "Energy"),
    ("BX", "BX", "Blackstone", 1, 0, "Financials"),
    ("PSX", "PSX", "Phillips 66", 1, 0, "Energy"),
    ("CEG", "CEG", "Constellation Energy", 1, 1, "Utilities"),
    ("GD", "GD", "General Dynamics", 1, 0, "Industrials"),
    ("MMM", "MMM", "3M Company", 1, 0, "Industrials"),
    ("ICE", "ICE", "Intercontinental Exchange", 1, 0, "Financials"),
    ("REGN", "REGN", "Regeneron Pharmaceuticals", 1, 1, "Healthcare"),
    ("USB", "USB", "US Bancorp", 1, 0, "Financials"),
    ("EMR", "EMR", "Emerson Electric", 1, 0, "Industrials"),
    ("UPS", "UPS", "United Parcel Service", 1, 0, "Industrials"),
    ("WM", "WM", "Waste Management", 1, 0, "Industrials"),
    ("CSX", "CSX", "CSX", 1, 1, "Industrials"),
    ("ADBE", "ADBE", "Adobe", 1, 1, "Technology"),
    ("CDNS", "CDNS", "Cadence Design Systems", 1, 1, "Technology"),
    ("TT", "TT", "Trane Technologies", 1, 0, "Industrials"),
    ("PNC", "PNC", "PNC Financial Services", 1, 0, "Financials"),
    ("INTU", "INTU", "Intuit", 1, 1, "Technology"),
    ("ELV", "ELV", "Elevance Health", 1, 0, "Healthcare"),
    ("RCL", "RCL", "Royal Caribbean Group", 1, 0, "Consumer Discretionary"),
    ("FTNT", "FTNT", "Fortinet", 1, 1, "Technology"),
    ("FCX", "FCX", "Freeport-McMoRan", 1, 0, "Materials"),
    ("SNPS", "SNPS", "Synopsys", 1, 1, "Technology"),
    ("MNST", "MNST", "Monster Beverage", 1, 1, "Consumer Staples"),
    ("PWR", "PWR", "Quanta Services", 1, 0, "Industrials"),
    ("CTAS", "CTAS", "Cintas", 1, 1, "Industrials"),
    ("MCO", "MCO", "Moody's", 1, 0, "Financials"),
    ("KKR", "KKR", "KKR & Co", 1, 0, "Financials"),
    ("AMT", "AMT", "American Tower", 1, 0, "Real Estate"),
    ("MSI", "MSI", "Motorola Solutions", 1, 0, "Technology"),
    ("CMCSA", "CMCSA", "Comcast", 1, 1, "Communication Services"),
    ("MDLZ", "MDLZ", "Mondelez International", 1, 1, "Consumer Staples"),
    ("DASH", "DASH", "DoorDash", 1, 1, "Consumer Discretionary"),
    ("ROST", "ROST", "Ross Stores", 1, 1, "Consumer Discretionary"),
    ("MELI", "MELI", "MercadoLibre", 0, 1, "Consumer Discretionary"),
    ("HON", "HON", "Honeywell International", 1, 1, "Industrials"),
    ("ORLY", "ORLY", "O'Reilly Automotive", 1, 1, "Consumer Discretionary"),
    ("AEP", "AEP", "American Electric Power", 1, 1, "Utilities"),
    ("MPWR", "MPWR", "Monolithic Power Systems", 1, 1, "Technology"),
    ("NXPI", "NXPI", "NXP Semiconductors", 1, 1, "Technology"),
    ("DDOG", "DDOG", "Datadog", 1, 1, "Technology"),
    ("FAST", "FAST", "Fastenal Company", 1, 1, "Industrials"),
    ("PCAR", "PCAR", "PACCAR", 1, 1, "Industrials"),
    ("IDXX", "IDXX", "IDEXX Laboratories", 1, 1, "Healthcare"),
    ("ADSK", "ADSK", "Autodesk", 1, 1, "Technology"),
    ("LITE", "LITE", "Lumentum Holdings", 1, 1, "Technology"),
    ("CCEP", "CCEP", "Coca-Cola Europacific Partners", 0, 1, "Consumer Staples"),
    ("XEL", "XEL", "Xcel Energy", 1, 1, "Utilities"),
    ("MSTR", "MSTR", "MicroStrategy", 0, 1, "Technology"),
    ("KDP", "KDP", "Keurig Dr Pepper", 1, 1, "Consumer Staples"),
    ("FANG", "FANG", "Diamondback Energy", 1, 1, "Energy"),
    ("PYPL", "PYPL", "PayPal Holdings", 1, 1, "Financials"),
    ("BKR", "BKR", "Baker Hughes Company", 1, 1, "Energy"),
    ("EXC", "EXC", "Exelon", 1, 1, "Utilities"),
    ("ROP", "ROP", "Roper Technologies", 1, 1, "Technology"),
    ("TRI", "TRI", "Thomson Reuters", 0, 1, "Industrials"),
    ("WDAY", "WDAY", "Workday", 1, 1, "Technology"),
    ("FER", "FER", "Ferrovial S.E.", 0, 1, "Industrials"),
    ("TTWO", "TTWO", "Take-Two Interactive", 1, 1, "Communication Services"),
    ("PAYX", "PAYX", "Paychex", 1, 1, "Technology"),
    ("RKLB", "RKLB", "Rocket Lab USA", 0, 1, "Industrials"),
    ("TER", "TER", "Teradyne", 1, 1, "Technology"),
    ("GEHC", "GEHC", "GE HealthCare Technologies", 1, 1, "Healthcare"),
    ("ALAB", "ALAB", "Astera Labs", 0, 1, "Technology"),
    ("NBIS", "NBIS", "Nebius Group", 0, 1, "Communication Services"),
    ("ODFL", "ODFL", "Old Dominion Freight Line", 1, 1, "Industrials"),
    ("MCHP", "MCHP", "Microchip Technology", 1, 1, "Technology"),
    ("CPRT", "CPRT", "Copart", 1, 1, "Industrials"),
    ("DXCM", "DXCM", "DexCom", 1, 1, "Healthcare"),
    ("CRWV", "CRWV", "CoreWeave", 0, 1, "Technology"),
    ("AXON", "AXON", "Axon Enterprise", 1, 1, "Industrials"),
    ("ALNY", "ALNY", "Alnylam Pharmaceuticals", 0, 1, "Healthcare"),
]


def fetch_shares_series(yf_symbol: str, start_date: str):
    """종목의 일별 발행주식수(우선) 또는 최신 발행주식수를 조회합니다."""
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

    # Fallback: fast_info 또는 info의 최신 발행주식수
    try:
        fi = ticker.fast_info
        sh = fi.get("shares") if hasattr(fi, "get") else getattr(fi, "shares", None)
        if sh and sh > 0:
            return yf_symbol, None, float(sh)
    except Exception:
        pass

    try:
        sh = ticker.info.get("sharesOutstanding")
        if sh and sh > 0:
            return yf_symbol, None, float(sh)
    except Exception:
        pass

    return yf_symbol, None, None


def main():
    parser = argparse.ArgumentParser(
        description="S&P 500 상위 + 나스닥 100 일별 실제 종가·시가총액 CSV 생성기"
    )
    parser.add_argument(
        "--start",
        default="2026-09-01",
        help="수집 시작일 (YYYY-MM-DD). 10/1 기준 1개월 변동 추적을 위해 기본값은 2026-09-01",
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
        default=12,
        help="발행주식수 병렬 조회 스레드 수 (기본값: 12)",
    )
    args = parser.parse_args()

    # yfinance end는 미포함(exclusive)이므로 +1일
    end_dt = datetime.strptime(args.end, "%Y-%m-%d") + timedelta(days=1)
    end_exclusive = end_dt.strftime("%Y-%m-%d")

    yf_symbols = [u[1] for u in UNIVERSE]
    print(f"[1/3] 총 {len(yf_symbols)}개 종목 일별 종가 다운로드 중 ({args.start} ~ {args.end})...")

    data = yf.download(
        tickers=yf_symbols,
        start=args.start,
        end=end_exclusive,
        auto_adjust=False,
        progress=True,
        threads=True,
    )

    if data.empty or "Close" not in data:
        print("오류: 가격 데이터를 가져오지 못했습니다. 네트워크 상태나 기간을 확인해 주세요.")
        sys.exit(1)

    close_df = data["Close"]
    if isinstance(close_df, pd.Series):
        close_df = close_df.to_frame(name=yf_symbols[0])
    close_df.index = pd.to_datetime(close_df.index).tz_localize(None).normalize()
    close_df = close_df.sort_index()

    print(f"[2/3] 발행주식수 조회 중 (스레드 {args.workers}개)...")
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
            if done_count % 25 == 0 or done_count == len(yf_symbols):
                print(f"  - 진행률: {done_count}/{len(yf_symbols)}")

    print(f"[3/3] CSV 생성 중 -> {args.output}")
    rows = []
    skipped = []

    for disp_ticker, yf_sym, name, in_sp500, in_ndx, sector in UNIVERSE:
        if yf_sym not in close_df.columns:
            skipped.append(disp_ticker)
            continue

        prices = close_df[yf_sym].dropna()
        if prices.empty:
            skipped.append(disp_ticker)
            continue

        s_hist = shares_series_map.get(yf_sym)
        s_scalar = shares_scalar_map.get(yf_sym)
        if s_hist is None and s_scalar is None:
            skipped.append(disp_ticker)
            continue

        # 일별 발행주식수를 거래일 인덱스에 맞춰 정렬 (과거값 보간)
        if s_hist is not None:
            aligned_shares = s_hist.reindex(prices.index, method="ffill").bfill()
        else:
            aligned_shares = pd.Series(s_scalar, index=prices.index)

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
        # 기존 JSON에 더 오래된 과거 기록이 있으면 병합(누적 DB 역할)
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
    print("\n완료!")
    print(f"  - 저장 파일: {args.output}")
    print(f"  - 총 레코드: {len(rows):,}건 ({len(unique_dates)}개 거래일: {unique_dates[0]} ~ {unique_dates[-1]})")
    if skipped:
        print(f"  - 데이터 미조회 종목({len(skipped)}개): {', '.join(skipped)}")
    print("  - 이제 HTML 화면 우측 상단의 'CSV/JSON 가져오기'에서 이 파일을 업로드하세요.")


if __name__ == "__main__":
    main()