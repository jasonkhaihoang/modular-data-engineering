"""AC-7, AC-8, TC-15, TC-16: io seam primitives (Delta roundtrip, parameterized SQL)."""

from data_platform.io import readers, writers


def test_spark_session(spark):
    assert spark.version.startswith("3.5")


def test_delta_roundtrip(spark, tmp_path):
    df = spark.createDataFrame([(1, "SGSIN"), (2, "NLRTM")], ["id", "locode"])
    path = tmp_path / "delta_test"
    writers.write_delta(df, path)
    back = readers.read_delta(spark, path)
    assert back.count() == 2


def test_parameterized_sql(spark):
    df = spark.createDataFrame([(1,), (5,), (10,)], ["teu"])
    df.createOrReplaceTempView("v_events")
    out = spark.sql(
        "select * from v_events where teu > :threshold",
        args={"threshold": 3},
    )
    assert out.count() == 2
