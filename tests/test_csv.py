import os
import tempfile
import csv
from ..articles_spark import count_pages_for_registrants_1day, top_n

def test_csv_in_out_roundtrip(spark):
    # Prepare a temporary directory for input & output
    with tempfile.TemporaryDirectory() as tmpdir:
        input_path = os.path.join(tmpdir, "hitlog.csv")
        output_path = os.path.join(tmpdir, "out_csv")

        # --- Step 1: Create a small realistic input CSV ---
        rows = [
            ["page_name","page_url","user_id","timestamp"],
            ["Article 1","/articles/1","user1","2025-01-01 09:00:00"],
            ["Article 2","/articles/2","user1","2025-01-01 09:01:00"],
            ["Register","/register","user1","2025-01-01 09:02:00"],
            ["Article 1","/articles/1","user2","2025-01-01 09:10:00"],
            ["Register","/register","user2","2025-01-01 09:11:00"],
            ["Article 3","/articles/3","user3","2025-01-01 09:20:00"],  # not registered → excluded
        ]
        with open(input_path, "w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerows(rows)

        # --- Step 2: Read it as Spark DataFrame ---
        df_hits = (
            spark.read.option("header", True)
                      .option("mode", "DROPMALFORMED")
                      .csv(input_path)
        )

        # --- Step 3: Run the pipeline for the given 1-day window ---
        counts = count_pages_for_registrants_1day(
            df_hits,
            day_start="2025-01-01 00:00:00",
            day_end_exclusive="2025-01-02 00:00:00",
            only_articles=True,
        )

        top3 = top_n(counts, 3)

        # --- Step 4: Write to CSV (as a single file) ---
        (
            top3.coalesce(1)
                .write
                .mode("overwrite")
                .option("header", True)
                .csv(output_path)
        )

        # --- Step 5: Read the written CSV back for verification ---
        # Spark writes part files under the output folder
        part_file = next(f for f in os.listdir(output_path) if f.startswith("part-"))
        full_path = os.path.join(output_path, part_file)

        with open(full_path, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            output_rows = list(reader)

        # --- Step 6: Assert expected output values ---
        expected = [
            {"page_name": "Article 1", "page_url": "/articles/1", "total": "2"},
            {"page_name": "Article 2", "page_url": "/articles/2", "total": "1"},
        ]

        # Convert lists to comparable dicts (order may differ)
        def norm(rows):
            return sorted(rows, key=lambda x: x["page_url"])

        assert norm(output_rows) == norm(expected), f"Output mismatch.\nGot: {output_rows}"

        # Sanity: ensure no non-registrant article (like Article 3) is included
        assert not any("/articles/3" in r["page_url"] for r in output_rows)
