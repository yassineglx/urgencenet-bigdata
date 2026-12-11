"""Small Delta Lake helpers shared by the Gold jobs (SQL only, no delta Python package)."""

from __future__ import annotations


def create_table(spark, path: str, schema: str) -> None:
    spark.sql(f"CREATE TABLE IF NOT EXISTS delta.`{path}` ({schema}) USING DELTA")


def merge_batch(path: str, keys: list[str]):
    """Return a foreachBatch function that upserts each micro-batch on `keys`."""
    condition = " AND ".join(f"t.{key} = s.{key}" for key in keys)

    def upsert(batch, _batch_id):
        if batch.isEmpty():
            return
        batch.createOrReplaceTempView("updates")
        batch.sparkSession.sql(
            f"MERGE INTO delta.`{path}` t USING updates s ON {condition} "
            "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
        )

    return upsert
