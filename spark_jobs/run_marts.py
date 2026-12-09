"""
Usage:
    python /opt/airflow/spark_jobs/run_marts.py
"""

from nyc311.aggregate.marts import create_marts
from nyc311.spark import get_spark_session


def main():
    spark = get_spark_session("nyc311-clean")
    try:
        create_marts()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
