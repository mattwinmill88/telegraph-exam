from ..articles_spark import (
    count_pages_for_registrants_1day,
    top_n,
)

def mk_df(spark, rows):
    schema = "page_name string, page_url string, user_id string, timestamp string"
    return spark.createDataFrame(rows, schema=schema)

def test_counts_for_registrants_only_articles(spark):
    rows = [
        # Day window: 2025-01-01
        ("A1", "/articles/1", "u1", "2025-01-01 09:00:00"),
        ("A2", "/articles/2", "u1", "2025-01-01 09:01:00"),
        ("Reg", "/register",  "u1", "2025-01-01 09:02:00"),

        ("A1", "/articles/1", "u2", "2025-01-01 10:00:00"),
        ("Reg", "/register",  "u2", "2025-01-01 10:01:00"),

        # u3 visits articles but never registers → excluded
        ("A2", "/articles/2", "u3", "2025-01-01 11:00:00"),
    ]
    df = mk_df(spark, rows)

    counts = count_pages_for_registrants_1day(
        df,
        day_start="2025-01-01 00:00:00",
        day_end_exclusive="2025-01-02 00:00:00",
        only_articles=True,
    )

    res = {(r["page_name"], r["page_url"]): r["total"] for r in counts.collect()}
    # u1 saw /articles/1 and /articles/2; u2 saw /articles/1
    assert res[("A1", "/articles/1")] == 2
    assert res[("A2", "/articles/2")] == 1
    assert ("/articles/2" not in [k[1] for k in res.keys() if "u3" in str(k)])  # u3 excluded

def test_counts_include_non_articles_when_flag_off(spark):
    rows = [
        ("Home",      "/home",     "u1", "2025-01-01 08:59:00"),
        ("A1",        "/articles/1","u1","2025-01-01 09:00:00"),
        ("Reg",       "/register",  "u1","2025-01-01 09:02:00"),
        ("Pricing",   "/pricing",   "u1","2025-01-01 09:03:00"),
    ]
    df = mk_df(spark, rows)

    counts = count_pages_for_registrants_1day(
        df,
        day_start="2025-01-01 00:00:00",
        day_end_exclusive="2025-01-02 00:00:00",
        only_articles=False,
    )
    got = { (r["page_name"], r["page_url"]): r["total"] for r in counts.collect() }
    # All u1 events in window should be counted, including /pricing
    assert got[("A1", "/articles/1")] == 1
    assert got[("Pricing", "/pricing")] == 1
    # /home is also in window → counted
    assert got[("Home", "/home")] == 1

def test_window_filters_outside_day(spark):
    rows = [
        ("A1", "/articles/1", "u1", "2024-12-31 23:59:59"),  # before window
        ("Reg","/register",   "u1", "2025-01-01 00:00:00"),  # inside window
        ("A2", "/articles/2", "u1", "2025-01-02 00:00:00"),  # at end (exclusive) -> out
    ]
    df = mk_df(spark, rows)
    counts = count_pages_for_registrants_1day(
        df,
        day_start="2025-01-01 00:00:00",
        day_end_exclusive="2025-01-02 00:00:00",
        only_articles=True,
    )
    # Only events strictly inside the window and by registrants are counted.
    got = list(counts.collect())
    assert got == []  # /articles/2 fell outside; /articles/1 was before window
