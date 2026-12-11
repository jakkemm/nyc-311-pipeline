from pyspark.sql import SparkSession


def get_spark_session(app_name: str = "nyc311") -> SparkSession:
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "America/New_York")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.15")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark