from pyspark.sql import functions as F

from nyc311 import config


def read_clean(spark):
    return spark.read.parquet(str(config.CLEAN_DIR))


def write_marts(aggregates):
    (
        aggregates.repartition("created_dt")
        .write.mode("overwrite")
        .partitionBy("created_dt")
        .parquet(str(config.MARTS_DIR / "geography"))
    )


def aggregate_geography(df, source_column):
    return (
        df.filter(F.col(source_column).isNotNull())
        .withColumn("geography_id", F.col(source_column))
        .groupBy("created_dt", "complaint_type", "geography_id")
        .agg(
            F.count("created_dt").alias("complaint_count"),
            F.count("response_hours").alias("resolved_count"),
            F.sum("response_hours").alias("total_response_hours"),
        )
        .withColumn("geography_type", F.lit(source_column))
    )


def create_marts(data):
    borough_mart = aggregate_geography(data, "borough")
    district_mart = aggregate_geography(data, "council_district")
    precinct_mart = aggregate_geography(data, "police_precinct")

    geography_mart = borough_mart.unionByName(district_mart).unionByName(precinct_mart)
    return geography_mart


def aggregate(spark):
    write_marts(create_marts(read_clean(spark)))


if __name__ == "__main__":
    from nyc311.spark import get_spark_session

    spark = get_spark_session()

    aggregate(spark)
