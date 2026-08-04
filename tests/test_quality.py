from weblog_pipeline.quality import filter_valid_methods, split_good_bad_records


def test_filter_valid_methods_keeps_only_known_verbs(spark):
    df = spark.createDataFrame([("GET",), ("FOO",), ("POST",)], ["method"])
    result = filter_valid_methods(df, ["GET", "POST"])
    assert sorted(r["method"] for r in result.collect()) == ["GET", "POST"]


def test_split_good_bad_records_by_null_critical_columns(spark):
    df = spark.createDataFrame(
        [("1.1.1.1", 200), (None, 200), ("1.1.1.2", None)],
        ["ip", "status"],
    )
    good, bad = split_good_bad_records(df, ["ip", "status"])
    assert good.count() == 1
    assert bad.count() == 2
    assert good.collect()[0]["ip"] == "1.1.1.1"
