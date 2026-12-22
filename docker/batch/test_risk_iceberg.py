"""Run only via make test-risk-iceberg inside the pinned image."""

from pathlib import Path
from tempfile import TemporaryDirectory


def main() -> None:
    from pyspark.sql import SparkSession

    with TemporaryDirectory() as root:
        spark = (
            SparkSession.builder.master("local[2]")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "16")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.catalog.lh", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.lh.type", "hadoop")
            .config("spark.sql.catalog.lh.warehouse", Path(root).as_uri())
            .getOrCreate()
        )
        try:
            spark.sparkContext.setLogLevel("WARN")
            spark.sql("CREATE NAMESPACE lh.gold")
            base = Path("sql/iceberg/gold_contract.sql").read_text()
            spark.sql(base.split(";", 1)[0])
            spark.sql(
                "INSERT INTO lh.gold.dim_date VALUES "
                "(20260430, DATE '2026-04-30', 2026, 2, 4, 30, 4, false, 'prior')"
            )
            ddl = Path("sql/iceberg/return_risk_contract.sql").read_text()
            for _ in range(2):
                spark.sql(ddl)
            assert spark.table("lh.gold.dim_date").first().date_key == 20260430
            target = "lh.gold.pred_order_return_risk"
            assert spark.table(target).count() == 0
            details = spark.sql(f"SHOW CREATE TABLE {target}").first()[0]
            assert "PARTITIONED BY (scoring_as_of_date)" in details
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
