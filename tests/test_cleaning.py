
from datetime import date, datetime

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from nyc311.transform.clean import (
    TARGET_FIELDS,
    add_derived,
    cast_types,
    clean,
    drop_unusable_rows,
    normalize,
    placeholders_to_null,
)


@pytest.fixture(scope="session")
def spark():
    """Create a local Spark session for testing."""
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("nyc311-cleaning-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    yield session
    session.stop()


# All raw API fields are strings before casting.
RAW_COLUMNS = [field.name for field in TARGET_FIELDS]

RAW_SCHEMA = StructType(
    [StructField(name, StringType(), True) for name in RAW_COLUMNS]
)


def make_raw_df(spark, *records):
    """Create a DataFrame with the complete raw Socrata schema."""
    rows = []

    for record in records:
        row = dict.fromkeys(RAW_COLUMNS)
        row.update(record)
        rows.append(tuple(row[column] for column in RAW_COLUMNS))

    return spark.createDataFrame(rows, schema=RAW_SCHEMA)



def test_cast_types(spark):
    df = make_raw_df(
        spark,
        {
            "unique_key": "12345",
            "created_date": "2027-01-01 10:30:00",
            "closed_date": "2027-01-12 12:30:00",
            "latitude": "67.0001",
            "longitude": "-69.0001",
        }
    )

    result = cast_types(df)
    row = result.first()

    assert isinstance(result.schema["created_date"].dataType, TimestampType)
    assert isinstance(result.schema["latitude"].dataType, DoubleType)
    assert isinstance(result.schema["unique_key"].dataType, StringType)

    assert row["created_date"] == datetime(2027, 1, 1, 10, 30)
    assert row["closed_date"] == datetime(2027, 1, 12, 12, 30)
    assert row["latitude"] == pytest.approx(67.0001)
    assert row["longitude"] == pytest.approx(-69.0001)

def test_placeholders_to_null(spark):
    df = make_raw_df(
        spark,
        {
            "unique_key": "12345",
            "complaint_type": "",
            "community_board": "N/A",
            "address_type": "NULL", 
            "incident_address": "UNSPECIFIED",
            "park_borough": "UNKNOWN"
        }
    )

    result = placeholders_to_null(df)
    row = result.first()

    assert row["complaint_type"] is None
    assert row["community_board"] is None
    assert row["address_type"] is None
    assert row["incident_address"] is None
    assert row["park_borough"] is None


def test_placeholders_to_null_trims_whitespace(spark):
    df = make_raw_df(
        spark,
        {
            "unique_key": "12345",
            "complaint_type": "  Noise  ",
            "descriptor": "  HEAVY NOISE  ",
            "agency": "  nypd  ",
        },
    )

    result = placeholders_to_null(df)
    row = result.first()

    assert row["complaint_type"] == "Noise"
    assert row["descriptor"] == "HEAVY NOISE"
    assert row["agency"] == "nypd"


def test_placeholders_to_null_is_case_insensitive(spark):
    df = make_raw_df(
        spark,
        {
            "unique_key": "12345",
            "complaint_type": "unknown",
            "descriptor": "n/a",
            "location_type": "unspecified",
        },
    )

    row = placeholders_to_null(df).first()

    assert row["complaint_type"] is None
    assert row["descriptor"] is None
    assert row["location_type"] is None


def test_drop_unusable_rows(spark):
    df = make_raw_df(
        spark,
        {"unique_key": "12345", "created_date": "2026-01-15 10:00:00"},
        {"unique_key": None, "created_date": "2026-01-15 11:00:00"},
        {"unique_key": "12347", "created_date": None},
        {"unique_key": None, "created_date": None}
    )

    typed = cast_types(df)
    result = drop_unusable_rows(typed)

    assert result.count() == 1
    assert result.first()["unique_key"] == "12345"

def test_normalize(spark):
    df = make_raw_df(
        spark,
        {
            "unique_key": "12345",
            "agency": "nypd",
            "borough": "brooklyn",
            "park_borough": "queens",
            "taxi_company_borough": "manhattan",
        },
        {
            "unique_key": "12346",
            "agency": "abba",
            "borough": "somewhere",
            "park_borough": "but definitely",
            "taxi_company_borough": "not a borough",
        },
    )

    rows = normalize(df).collect()

    valid = rows[0]
    invalid = rows[1]

    assert valid["agency"] == "NYPD"
    assert valid["borough"] == "BROOKLYN"
    assert valid["park_borough"] == "QUEENS"
    assert valid["taxi_company_borough"] == "MANHATTAN"

    assert invalid["agency"] == "ABBA"
    assert invalid["borough"] is None
    assert invalid["park_borough"] is None
    assert invalid["taxi_company_borough"] is None

def test_add_derived(spark):
    schema = StructType([
        StructField("unique_key", StringType(), True),
        StructField("created_date", TimestampType(), True),
        StructField("closed_date", TimestampType(), True),
    ])

    df = spark.createDataFrame(
        [
            ("12345", datetime(2026, 1, 1, 10, 0), datetime(2026, 1, 1, 12, 30)),
            ("12346", datetime(2026, 1, 1, 10, 0), None),
            ("12347", datetime(2026, 1, 1, 12, 0), datetime(2026, 1, 1, 10, 0)),
        ],
        schema=schema,
    )

    rows = {
        row["unique_key"]: row
        for row in add_derived(df).collect()
    }

    assert rows["12345"]["created_dt"] == date(2026, 1, 1)
    assert rows["12345"]["response_hours"] == pytest.approx(2.5)
    assert rows["12346"]["response_hours"] is None
    assert rows["12347"]["response_hours"] is None


def test_clean_applies_all_transformations(spark):
    df = make_raw_df(
        spark,
        {
            "unique_key": "12345",
            "created_date": "2026-01-01 10:00:00",
            "closed_date": "2026-01-01 12:00:00",
            "agency": " nypd ",
            "complaint_type": " Noise ",
            "descriptor": " N/A ",
            "borough": " brooklyn ",
            "park_borough": " queens ",
            "taxi_company_borough": " unknown ",
            "latitude": "40.7128",
            "longitude": "-74.0060",
        },
        {
            "unique_key": "12346",
            "created_date": "2026-01-01 11:00:00",
            "closed_date": None,
            "agency": " fdny ",
            "complaint_type": " Heat ",
            "borough": "somewhere",
        },
        {
            "unique_key": "12347",
            "created_date": "2026-01-01 12:00:00",
            "closed_date": "2026-01-01 10:00:00",
            "agency": "nypd",
        },
        {
            "unique_key": None,
            "created_date": "2026-01-01 10:00:00",
        },
        {
            "unique_key": "12349",
            "created_date": None,
        },
    )

    result = clean(df)

    rows = {
        row["unique_key"]: row
        for row in result.collect()
    }

    # Rows without a key or creation date are removed.
    assert len(rows) == 3
    assert "12349" not in rows

    # String cleaning and normalization.
    first = rows["12345"]

    assert first["agency"] == "NYPD"
    assert first["complaint_type"] == "Noise"
    assert first["descriptor"] is None

    assert first["borough"] == "BROOKLYN"
    assert first["park_borough"] == "QUEENS"
    assert first["taxi_company_borough"] is None

    # Type casting.
    assert first["latitude"] == pytest.approx(40.7128)

    # Derived columns.
    assert first["created_dt"] == date(2026, 1, 1)
    assert first["response_hours"] == pytest.approx(2.0)

    # Open complaint.
    assert rows["12346"]["response_hours"] is None

    # Negative response time.
    assert rows["12347"]["response_hours"] is None
