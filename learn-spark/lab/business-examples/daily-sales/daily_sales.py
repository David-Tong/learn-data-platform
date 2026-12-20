import csv
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


def main():
    spark = SparkSession.builder.appName("daily-sales").getOrCreate()
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    try:
        # This small teaching dataset is read by the driver, then distributed by Spark.
        with Path("/opt/spark/business-example/orders.csv").open(newline="", encoding="utf-8") as source:
            rows = [
                (row["order_id"], row["order_date"], row["product"],
                 int(row["quantity"]), int(row["unit_price_cents"]), row["status"])
                for row in csv.DictReader(source)
            ]
        orders = spark.createDataFrame(
            rows, "order_id string, order_date string, product string, "
                  "quantity int, unit_price_cents int, status string"
        ).repartition(2)
        result = (
            orders.filter(F.col("status") == "paid")
            .groupBy("order_date", "product")
            .agg(F.sum("quantity").alias("units"),
                 F.sum(F.col("quantity") * F.col("unit_price_cents")).alias("revenue_cents"))
            .orderBy("order_date", "product")
        )
        print("DAILY_SALES_RESULT", flush=True)
        result.show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
