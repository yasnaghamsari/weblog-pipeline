from weblog_pipeline.parsing import parse_raw_logs

TIMESTAMP_FORMAT = "dd/MMM/yyyy:HH:mm:ss Z"

SAMPLE_LINES = [
    '199.72.81.55 - - [01/Jul/1995:00:00:01 -0400] "GET /history/apollo/ HTTP/1.0" 200 6245',
    'unicomp6.unicomp.net - - [01/Jul/1995:00:00:06 -0400] "GET /shuttle/countdown/ HTTP/1.0" 200 3985',
]


def test_parse_extracts_expected_fields(spark):
    raw_df = spark.createDataFrame([(line,) for line in SAMPLE_LINES], ["value"])
    parsed = parse_raw_logs(raw_df, TIMESTAMP_FORMAT)
    rows = {r["ip"]: r for r in parsed.collect()}

    row = rows["199.72.81.55"]
    assert row["method"] == "GET"
    assert row["url"] == "/history/apollo/"
    assert row["status"] == 200
    assert row["bytes"] == 6245
    assert row["timestamp"] is not None


def test_parse_produces_nulls_for_malformed_lines(spark):
    raw_df = spark.createDataFrame([("this is not a valid log line",)], ["value"])
    parsed = parse_raw_logs(raw_df, TIMESTAMP_FORMAT)
    row = parsed.collect()[0]

    assert row["status"] is None
    assert row["bytes"] is None
    assert row["timestamp"] is None


def test_parse_handles_dash_bytes_field(spark):
    # NCSA logs use "-" for byte count when no content was returned.
    line = '10.0.0.1 - - [01/Jul/1995:00:00:01 -0400] "GET /missing HTTP/1.0" 404 -'
    raw_df = spark.createDataFrame([(line,)], ["value"])
    parsed = parse_raw_logs(raw_df, TIMESTAMP_FORMAT)
    row = parsed.collect()[0]

    assert row["status"] == 404
    assert row["bytes"] is None
