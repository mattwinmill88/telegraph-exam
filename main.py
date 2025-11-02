import argparse
from pyspark.sql import SparkSession
from articles_spark import count_pages_for_registrants_1day, top_n

def parse_args():
    p = argparse.ArgumentParser(description="Top pages among users who registered in a 1-day window.")
    p.add_argument("--input", required=True, help="Path to input hitlog CSV")
    p.add_argument("--output", required=True, help="Path to output CSV (folder)")
    p.add_argument("--day_start", required=True, help="e.g. '2025-01-01 00:00:00'")
    p.add_argument("--day_end", required=True, help="e.g. '2025-01-02 00:00:00'")
    p.add_argument("--top_k", type=int, default=3)
    p.add_argument("--only_articles", action="store_true", help="Restrict to /articles/*")
    return p.parse_args()

def main():
    args = parse_args()
    spark = SparkSession.builder.appName("telegraph-registrant-pages-1day").getOrCreate()

    df_hits = (
        spark.read.option("header", True)
                  .option("mode", "DROPMALFORMED")
                  .csv(args.input)
    )

    counts = count_pages_for_registrants_1day(
        df_hits,
        day_start=args.day_start,
        day_end_exclusive=args.day_end,
        only_articles=args.only_articles,
    )
    topk = top_n(counts, args.top_k)

    (topk.coalesce(1)
         .write.mode("overwrite")
         .option("header", True)
         .csv(args.output))

    spark.stop()

if __name__ == "__main__":
    main()
