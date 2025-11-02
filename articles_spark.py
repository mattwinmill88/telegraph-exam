from __future__ import annotations
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

REGISTER_URL = "/register"
ARTICLE_PREFIX = "/articles/"

def with_parsed_timestamp(df: DataFrame) -> DataFrame:
    ts = F.coalesce(
        F.to_timestamp("timestamp", "yyyy-MM-dd HH:mm:ss"),
        F.to_timestamp("timestamp", "yyyy-MM-dd'T'HH:mm:ss"),
        F.to_timestamp("timestamp", "yyyy/MM/dd HH:mm:ss"),
        F.to_timestamp("timestamp", "dd/MM/yyyy HH:mm:ss"),
        F.to_timestamp("timestamp"),
    )
    return df.withColumn("ts", ts)

def count_pages_for_registrants_1day(
    df_hits: DataFrame,
    day_start: str,
    day_end_exclusive: str,
    only_articles: bool = True,
) -> DataFrame:
    """
    Implements:
      1) Filter to 1-day window [day_start, day_end_exclusive)
      2) user_ids = distinct users where page_url == '/register'
      3) events where user_id in user_ids (still within the same window)
      4) count occurrences of page_url (and page_name for readability)

    Args:
        df_hits: columns (page_name, page_url, user_id, timestamp)
        day_start: e.g. '2025-01-01 00:00:00'
        day_end_exclusive: e.g. '2025-01-02 00:00:00'
        only_articles: if True, keep only URLs starting with '/articles/'

    Returns:
        DataFrame[page_name: string, page_url: string, total: long]
    """
    df = (
        df_hits.select("page_name", "page_url", "user_id", "timestamp")
               .transform(with_parsed_timestamp)
               .filter(F.col("ts").isNotNull())
               .filter((F.col("ts") >= F.to_timestamp(F.lit(day_start))) &
                       (F.col("ts") <  F.to_timestamp(F.lit(day_end_exclusive))))
               .filter(F.col("user_id").isNotNull() & (F.col("user_id") != ""))
    )

    # 2) users who hit /register in the window
    df_regs = (
        df.filter(F.col("page_url") == REGISTER_URL)
          .select("user_id")
          .distinct()
    )

    # 3) events for those users (still within the same 1-day window)
    df_events = df.join(df_regs, on="user_id", how="inner")

    # Optional: restrict to articles
    if only_articles:
        df_events = df_events.filter(F.col("page_url").startswith(ARTICLE_PREFIX))

    # 4) count occurrences of page_url
    counts = (
        df_events.groupBy("page_name", "page_url")
                 .agg(F.count(F.lit(1)).alias("total"))
    )
    return counts

def top_n(df_counts: DataFrame, n: int = 3) -> DataFrame:
    return df_counts.orderBy(F.desc("total"), F.asc("page_name"), F.asc("page_url")).limit(n)
