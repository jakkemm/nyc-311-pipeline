"""
Usage:
    python /opt/airflow/spark_jobs/stage_pg_write.py load_id
"""
import argparse

from nyc311.load.postgres import stage_data
from nyc311.spark import get_spark_session


def main():
    parser = argparse.ArgumentParser(description="Stage aggregated mart")
    parser.add_argument("load_id", type=str)
    args = parser.parse_args()
    
    spark = get_spark_session("nyc311-clean")
    try:
        stage_data(spark, args.load_id)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
