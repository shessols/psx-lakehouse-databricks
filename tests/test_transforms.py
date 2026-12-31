from datetime import date, datetime, timedelta

import pytest

from pyspark.sql import functions as F

from psx_lakehouse import transforms as T
from psx_lakehouse.ingest import months_between
from psx_lakehouse.pipeline import LocalStore, gold, quality_checks, silver


def raw_rows(spark, rows):
    cols = "symbol string, date timestamp, open double, high double, low double, close double, volume long"
    return spark.createDataFrame(rows, cols)


def d(i):
    return datetime(2026, 1, 1) + timedelta(days=i)


def test_months_between():
    assert months_between("2016-11-15", "2017-02-01") == ["2016-11", "2016-12", "2017-01", "2017-02"]


def test_silver_dedupes_latest_ingest_and_quarantines(spark):
    old = T.to_bronze(raw_rows(spark, [("abc", d(0), 10.0, 11.0, 9.0, 10.0, 100)]), use_file_metadata=False)
    old = old.withColumn("_ingested_at", F.lit(datetime(2026, 1, 1)))
    new = T.to_bronze(raw_rows(spark, [
        ("ABC", d(0), 10.0, 11.0, 9.0, 10.5, 200),   # restated row: must win
        ("ABC", d(1), 10.0, 9.0, 11.0, 10.0, 100),   # high < low
        ("XYZ", d(1), 0.0, 1.0, 0.0, 1.0, 100),      # zero price
    ]), use_file_metadata=False)
    clean, quarantine = T.to_silver(old.unionByName(new))
    c = clean.collect()
    assert len(c) == 1 and c[0]["symbol"] == "ABC" and c[0]["close"] == 10.5 and c[0]["volume"] == 200
    assert sorted(r["_dq_issue"] for r in quarantine.collect()) == ["high_below_low", "non_positive_price"]


def test_split_is_back_adjusted(spark):
    # 2-for-1 split on day 2: price 100 -> 50. Earlier prices should halve.
    rows = [("S", date(2026, 1, 1 + i), c, c, c, c, 1000) for i, c in enumerate([100.0, 102.0, 51.0, 52.0])]
    df = spark.createDataFrame(rows, "symbol string, trade_date date, open double, high double, low double, close double, volume long")
    adj, events = T.adjust_corporate_actions(df)
    closes = [r["close"] for r in adj.orderBy("trade_date").collect()]
    assert closes == [50.0, 51.0, 51.0, 52.0]
    assert adj.orderBy("trade_date").first()["volume"] == 2000
    ev = events.collect()
    assert len(ev) == 1 and ev[0]["ratio"] == 0.5


def test_normal_moves_are_not_adjusted(spark):
    rows = [("S", date(2026, 1, 1 + i), c, c, c, c, 1000) for i, c in enumerate([100.0, 109.0, 99.0])]
    df = spark.createDataFrame(rows, "symbol string, trade_date date, open double, high double, low double, close double, volume long")
    adj, events = T.adjust_corporate_actions(df)
    assert events.count() == 0
    assert [r["close"] for r in adj.orderBy("trade_date").collect()] == [100.0, 109.0, 99.0]


def test_movers_rank_only_liquid_stocks(spark):
    rows = []
    for sym, closes, vol in [("UP", [10, 11], 200_000), ("DOWN", [10, 9.2], 200_000),
                             ("THIN", [10, 5], 10), ("PENNY", [2, 1.5], 900_000)]:
        for i, c in enumerate(closes):
            rows.append((sym, date(2026, 1, 1 + i), float(c), float(c), float(c), float(c), vol, float(c), 1.0))
    adj = spark.createDataFrame(rows, "symbol string, trade_date date, open double, high double, low double, close double, volume long, close_raw double, adj_factor double")
    movers = T.mart_daily_movers(T.fct_daily_prices(adj)).collect()
    assert {r["symbol"] for r in movers} == {"UP", "DOWN"}
    loser = [r for r in movers if r["loser_rank"] == 1][0]
    assert loser["symbol"] == "DOWN" and loser["pct_change"] == -8.0


def test_full_pipeline_on_local_store(spark, tmp_path):
    vol = tmp_path / "volume"
    (vol / "stocks").mkdir(parents=True)
    rows = []
    for s_i, sym in enumerate(["AAA", "BBB", "CCC"]):
        price = 50.0 + s_i
        for i in range(400):
            price *= 1.0 + (0.004 if sym == "AAA" else -0.001 if sym == "BBB" else 0.001)
            rows.append((sym, d(i), price, price * 1.01, price * 0.99, price, 500_000))
    raw_rows(spark, rows).write.parquet(str(vol / "prices"))
    (vol / "stocks" / "stocks.csv").write_text("symbol,name,sector\nAAA,A Co,Cement\nBBB,B Co,Banks\nCCC,C Co,Banks\n")
    store = LocalStore(spark, str(tmp_path / "tables"))
    from psx_lakehouse.pipeline import bronze_batch
    assert bronze_batch(spark, store, str(vol)) == 1200
    assert silver(store)["quarantined"] == 0
    assert gold(store)["fact_rows"] == 1200
    assert all(c["passed"] for c in quality_checks(store))
    mom = store.read("gold_momentum_monthly")
    assert mom.count() > 0
    assert store.read("gold_strategy_summary").count() == 2
    assert store.read("gold_volume_spikes").count() == 0   # steady 500k volume every day
    # rerun: silver upsert must stay duplicate-free
    bronze_batch(spark, store, str(vol))
    silver(store)
    assert store.read("silver_daily_prices").count() == 1200


def prices(spark, rows):
    """rows: (symbol, day_offset, close, volume). OHLC all equal to close."""
    data = [(s, date(2026, 1, 1 + i), float(c), float(c), float(c), float(c), v, float(c), 1.0)
            for s, i, c, v in rows]
    return spark.createDataFrame(
        data, "symbol string, trade_date date, open double, high double, low double, close double, "
              "volume long, close_raw double, adj_factor double")


def test_each_quality_rule_flags_its_own_issue(spark):
    bad = [
        ("A", d(0), 10.0, 11.0, 9.0, 10.0, 100),    # valid
        ("B", d(0), 10.0, 11.0, 9.0, 10.0, -5),     # negative volume
        ("C", d(0), 10.0, 11.0, 9.0, 12.0, 100),    # close above high
        ("D", d(0), 12.0, 11.0, 9.0, 10.0, 100),    # open above high
    ]
    bronze = T.to_bronze(raw_rows(spark, bad), use_file_metadata=False).withColumnRenamed("date", "trade_date")
    out = T.quality_flags(bronze)
    flags = {r["symbol"]: r["_dq_issue"] for r in out.collect()}
    assert flags == {"A": None, "B": "negative_volume", "C": "close_outside_range", "D": "open_outside_range"}


def test_market_breadth_counts_and_ratio(spark):
    fct = T.fct_daily_prices(prices(spark, [
        ("UP1", 0, 10, 200_000), ("UP1", 1, 11, 200_000),
        ("UP2", 0, 10, 200_000), ("UP2", 1, 10.5, 200_000),
        ("DN1", 0, 10, 200_000), ("DN1", 1, 9, 200_000),
    ]))
    day2 = T.mart_market_breadth(fct).filter(F.col("trade_date") == date(2026, 1, 2)).first()
    assert day2["stocks_traded"] == 3 and day2["advancers"] == 2 and day2["decliners"] == 1
    assert day2["breadth_ratio"] == 2.0


def test_sector_rollup_and_unknown_bucket(spark):
    fct = T.fct_daily_prices(prices(spark, [
        ("BNK1", 0, 10, 200_000), ("BNK1", 1, 11, 200_000),
        ("BNK2", 0, 10, 200_000), ("BNK2", 1, 9, 200_000),
        ("ORPH", 0, 10, 200_000), ("ORPH", 1, 10.5, 200_000),   # not in the stocks table
    ]))
    stocks = spark.createDataFrame([("bnk1", "BANKS"), (" BNK2", "BANKS")], "symbol string, sector string")
    res = {r["sector"]: r for r in T.mart_sector_daily(fct, stocks).collect()}
    assert res["BANKS"]["stocks"] == 2 and res["BANKS"]["advancers"] == 1 and res["BANKS"]["decliners"] == 1
    assert res["BANKS"]["avg_pct_change"] == 0.0
    assert res["UNKNOWN"]["stocks"] == 1


def test_moving_average_and_first_day_return(spark):
    fct = T.fct_daily_prices(prices(spark, [("S", i, c, 200_000) for i, c in enumerate([10, 20, 30])]))
    rows = fct.orderBy("trade_date").collect()
    assert rows[0]["pct_change"] is None                      # no previous close on day one
    assert rows[1]["pct_change"] == 100.0
    assert rows[2]["sma_20"] == 20.0                          # mean of the three closes so far


def month_ends(spark, rows):
    """rows: (symbol, month_number_2026, close, value_traded) -> one gold-fact row per month."""
    data = [(s, date(2026, m, 25), float(c), float(v)) for s, m, c, v in rows]
    return spark.createDataFrame(data, "symbol string, trade_date date, close double, value_traded double")


MOMENTUM_ROWS = [
    # A wins Jan->Feb, B wins Feb->Mar; C has huge moves but trades too little to count
    ("A", 1, 10, 1_000), ("A", 2, 20, 1_000), ("A", 3, 22, 1_000), ("A", 4, 22, 1_000),
    ("B", 1, 10, 1_000), ("B", 2, 11, 1_000), ("B", 3, 22, 1_000), ("B", 4, 11, 1_000),
    ("C", 1, 10, 100), ("C", 2, 100, 100), ("C", 3, 100, 100), ("C", 4, 100, 100),
]


def test_momentum_buys_last_months_winner_and_tracks_next_month(spark):
    out = T.mart_momentum_monthly(month_ends(spark, MOMENTUM_ROWS), top_n=1, lookback=1,
                                  min_value_traded=500).orderBy("month").collect()
    # Jan has no lookback return yet and Apr has no next month, so two months remain
    assert [r["month"] for r in out] == [date(2026, 2, 1), date(2026, 3, 1)]
    feb, mar = out
    assert feb["momentum_basket"] == "A" and mar["momentum_basket"] == "B"
    assert feb["eligible_stocks"] == 2                         # C filtered out by value traded
    assert feb["momentum_ret"] == 0.1 and feb["market_ret"] == 0.55
    assert mar["momentum_ret"] == -0.5 and mar["market_ret"] == -0.25
    assert mar["momentum_growth"] == 0.55 and mar["market_growth"] == 1.1625


def test_strategy_summary_annual_return_and_drawdown(spark):
    momentum = T.mart_momentum_monthly(month_ends(spark, MOMENTUM_ROWS), top_n=1, lookback=1,
                                       min_value_traded=500)
    res = {r["strategy"]: r for r in T.strategy_summary(momentum).collect()}
    mom, mkt = res["Momentum top 10 (12-month)"], res["Market, equal weight"]
    assert mom["months"] == 2 and mkt["months"] == 2
    assert mom["annual_return_pct"] == -97.23 and mom["worst_drawdown_pct"] == -50.0
    assert mkt["annual_return_pct"] == 146.81 and mkt["worst_drawdown_pct"] == -25.0


def test_volatility_20d_is_null_until_20_returns_then_annualised(spark):
    import math
    import statistics

    closes = [100.0]
    for i in range(30):                                    # alternate +2% / -1% days
        closes.append(closes[-1] * (1.02 if i % 2 == 0 else 0.99))
    fct = T.fct_daily_prices(prices(spark, [("V", i, c, 200_000) for i, c in enumerate(closes)]))
    rows = fct.orderBy("trade_date").collect()
    # day 0 has no return, so the first full 20-return window ends on day 20
    assert all(r["volatility_20d"] is None for r in rows[:20])
    last20 = [r["pct_change"] for r in rows[-20:]]
    expected = round(statistics.stdev(last20) * math.sqrt(T.TRADING_DAYS_PER_YEAR), 3)
    assert rows[-1]["volatility_20d"] == pytest.approx(expected, abs=0.001)
    assert rows[-1]["volatility_20d"] > 20                 # ~1.5% daily swings is ~24% a year


def test_volatility_20d_is_zero_for_a_steady_climb(spark):
    closes = [100.0 * 1.01 ** i for i in range(25)]
    fct = T.fct_daily_prices(prices(spark, [("S", i, c, 200_000) for i, c in enumerate(closes)]))
    last = fct.orderBy(F.col("trade_date").desc()).first()
    assert last["volatility_20d"] == pytest.approx(0.0, abs=0.01)


def test_volume_spikes_use_the_20_sessions_before_the_day(spark):
    rows = [("SPK", i, 10.0, 200_000) for i in range(20)] + [("SPK", 20, 11.0, 1_000_000)]
    rows += [("NEW", i, 10.0, 200_000) for i in range(10)] + [("NEW", 10, 10.0, 2_000_000)]
    rows += [("CALM", i, 10.0, 200_000) for i in range(21)]
    spikes = T.mart_volume_spikes(T.fct_daily_prices(prices(spark, rows))).collect()
    assert [r["symbol"] for r in spikes] == ["SPK"]          # NEW has only 10 earlier sessions
    spk = spikes[0]
    assert spk["volume_ratio"] == 5.0 and spk["avg_volume_prev_20"] == 200_000
    assert spk["pct_change"] == 10.0 and spk["spike_rank"] == 1


def test_volume_spikes_skip_illiquid_and_small_spikes(spark):
    rows = [("PENNY", i, 2.0, 200_000) for i in range(20)] + [("PENNY", 20, 2.0, 2_000_000)]
    rows += [("MILD", i, 10.0, 200_000) for i in range(20)] + [("MILD", 20, 10.0, 500_000)]
    assert T.mart_volume_spikes(T.fct_daily_prices(prices(spark, rows))).count() == 0
