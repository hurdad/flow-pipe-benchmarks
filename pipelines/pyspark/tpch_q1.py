import argparse

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, lit
from pyspark.sql.functions import sum as sum_
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)


def lineitem_schema():
    return StructType(
        [
            StructField("l_orderkey", LongType(), False),
            StructField("l_partkey", LongType(), False),
            StructField("l_suppkey", LongType(), False),
            StructField("l_linenumber", IntegerType(), False),
            StructField("l_quantity", DoubleType(), False),
            StructField("l_extendedprice", DoubleType(), False),
            StructField("l_discount", DoubleType(), False),
            StructField("l_tax", DoubleType(), False),
            StructField("l_returnflag", StringType(), False),
            StructField("l_linestatus", StringType(), False),
            StructField("l_shipdate", DateType(), False),
            StructField("l_commitdate", DateType(), False),
            StructField("l_receiptdate", DateType(), False),
            StructField("l_shipinstruct", StringType(), False),
            StructField("l_shipmode", StringType(), False),
            StructField("l_comment", StringType(), False),
        ]
    )


def read_lineitem(spark, path, fmt, delimiter):
    if fmt == "parquet":
        return spark.read.parquet(path)
    return (
        spark.read.format("csv")
        .option("delimiter", delimiter)
        .option("header", "false")
        .schema(lineitem_schema())
        .load(path)
    )


def main():
    parser = argparse.ArgumentParser(description="TPC-H Q1 (Spark)")
    parser.add_argument("--input", required=True, help="Path to lineitem data")
    parser.add_argument("--format", default="parquet", choices=["parquet", "csv"])
    parser.add_argument("--delimiter", default="|")
    parser.add_argument("--output", required=True, help="Output path")
    parser.add_argument("--output-format", default="parquet", choices=["parquet", "csv"])
    args = parser.parse_args()

    spark = SparkSession.builder.appName("tpch-q1").getOrCreate()
    lineitem = read_lineitem(spark, args.input, args.format, args.delimiter)

    cutoff_date = col("l_shipdate") <= lit("1998-09-02").cast("date")
    filtered = lineitem.filter(cutoff_date)

    result = (
        filtered.groupBy("l_returnflag", "l_linestatus")
        .agg(
            sum_("l_quantity").alias("sum_qty"),
            sum_("l_extendedprice").alias("sum_base_price"),
            sum_(col("l_extendedprice") * (1 - col("l_discount"))).alias("sum_disc_price"),
            sum_(col("l_extendedprice") * (1 - col("l_discount")) * (1 + col("l_tax"))).alias("sum_charge"),
            avg("l_quantity").alias("avg_qty"),
            avg("l_extendedprice").alias("avg_price"),
            avg("l_discount").alias("avg_disc"),
            count("*").alias("count_order"),
        )
        .orderBy("l_returnflag", "l_linestatus")
    )

    if args.output_format == "parquet":
        result.write.mode("overwrite").parquet(args.output)
    else:
        # One part file: the result is a few rows.
        result.coalesce(1).write.mode("overwrite").option("header", True).csv(args.output)

    spark.stop()


if __name__ == "__main__":
    main()
