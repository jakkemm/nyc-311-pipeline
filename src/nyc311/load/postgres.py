from pathlib import Path

from pyspark.sql import functions as F

from nyc311 import config, db

COLUMN_ORDER = [
    "created_dt",
    "geography_type",
    "geography_id",
    "complaint_type",
    "complaint_count",
    "resolved_count",
    "total_response_hours",
]

STAGING_TABLE = "stg_mart_geography_daily"
TARGET_TABLE = "mart_geography_daily"


def read_marts(spark):
    return spark.read.parquet(str(Path(config.MARTS_DIR) / "geography"))


def write_staging(data, load_id):
    hook = db._hook()
    conn = hook.get_connection(db.PG_CONN_ID)
    jdbc_url = f"jdbc:postgresql://{conn.host}:{conn.port or 5432}/{conn.schema}"

    hook.run(f"DELETE FROM {STAGING_TABLE} WHERE load_id = %s", parameters=(load_id,))

    staged = (
        data.select(*COLUMN_ORDER)
        .withColumn("load_id", F.lit(load_id))
        .select("load_id", *COLUMN_ORDER)
    )

    (
        staged.write.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", STAGING_TABLE)
        .option("user", conn.login)
        .option("password", conn.password)
        .option("driver", "org.postgresql.Driver")
        .option("batchsize", "1000")
        .option("numPartitions", "4")
        .mode("append")
        .save()
    )


def create_marts_tables():
    statements = [
        f"""
        CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
            id BIGSERIAL PRIMARY KEY,
            created_dt DATE NOT NULL,
            geography_type TEXT NOT NULL,
            geography_id TEXT NOT NULL,
            complaint_type TEXT NOT NULL,
            complaint_count INTEGER NOT NULL,
            resolved_count INTEGER NOT NULL,
            total_response_hours DOUBLE PRECISION,
            CONSTRAINT uq_mart_geo_daily_grain UNIQUE (
                created_dt,
                geography_type,
                geography_id,
                complaint_type
            )
        );
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {STAGING_TABLE} (
            load_id TEXT NOT NULL,
            created_dt DATE NOT NULL,
            geography_type TEXT NOT NULL,
            geography_id TEXT NOT NULL,
            complaint_type TEXT NOT NULL,
            complaint_count INTEGER NOT NULL,
            resolved_count INTEGER NOT NULL,
            total_response_hours DOUBLE PRECISION
        );
        """,
        f"""
        CREATE INDEX IF NOT EXISTS idx_stg_mart_geo_load_id
        ON {STAGING_TABLE} (load_id);
        """,
        f"""
        CREATE INDEX IF NOT EXISTS idx_mart_geo_created_dt
        ON {TARGET_TABLE} (created_dt);
        """,
    ]

    hook = db._hook()
    hook.run(statements)


def publish_mart(load_id):
    hook = db._hook()
    conn = hook.get_conn()

    merge_sql = f"""
        INSERT INTO {TARGET_TABLE} (
            created_dt,
            geography_type,
            geography_id,
            complaint_type,
            complaint_count,
            resolved_count,
            total_response_hours
        )
        SELECT
            created_dt,
            geography_type,
            geography_id,
            complaint_type,
            complaint_count,
            resolved_count,
            total_response_hours
        FROM {STAGING_TABLE}
        WHERE load_id = %(load_id)s
        ON CONFLICT (
            created_dt,
            geography_type,
            geography_id,
            complaint_type
        )
        DO UPDATE SET
            complaint_count = EXCLUDED.complaint_count,
            resolved_count = EXCLUDED.resolved_count,
            total_response_hours = EXCLUDED.total_response_hours;
    """

    try:
        with conn, conn.cursor() as cursor:
            cursor.execute(
                f"SELECT COUNT(*) FROM {STAGING_TABLE} WHERE load_id = %(load_id)s",
                {"load_id": load_id},
            )

            staged_count = cursor.fetchone()[0]
            if staged_count == 0:
                raise ValueError(f"No staged records found for load_id={load_id}")

            cursor.execute(
                merge_sql,
                {"load_id": load_id},
            )
            affected_rows = cursor.rowcount

            cursor.execute(
                f"DELETE FROM {STAGING_TABLE} WHERE load_id = %(load_id)s",
                {"load_id": load_id},
            )
        print(f"Published {affected_rows} rows from load_id={load_id}")
    finally:
        conn.close()


def stage_data(spark, load_id):
    data = read_marts(spark)
    write_staging(data, load_id)
