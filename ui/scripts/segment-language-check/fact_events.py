"""fact_events for the segment-language check: the shape of ecarbrowser's
fact_events, built from the beacon query strings the check captured.

Input `beacons`: one JSON line per beacon, {"q": "<query string of /t.gif>"}.
The language reaches the segment extract only through props['bl']: props is
the parsed query map without e, p and t.
"""

from urllib.parse import parse_qsl

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import MapType, StringType


def transform(spark, inputs: dict[str, DataFrame]) -> dict[str, DataFrame]:
    parse = F.udf(lambda q: dict(parse_qsl(q or "")), MapType(StringType(), StringType()))
    m = parse(F.col("q"))
    df = inputs["beacons"].select(m.alias("m"))
    out = df.select(
        F.lit("check.example").alias("website_domain"),
        F.col("m")["uid"].alias("canonical_user_id"),
        F.col("m")["sid"].alias("session_id"),
        F.timestamp_millis(F.col("m")["t"].cast("bigint")).alias("edge_time"),
        F.col("m")["e"].alias("event_type"),
        F.col("m")["p"].alias("page_path"),
        F.col("m")["ref"].alias("session_referrer"),
        F.lit("FI").alias("country"),
        F.lit("desktop").alias("device_type"),
        F.map_filter(F.col("m"), lambda k, v: ~k.isin("e", "p", "t")).alias("props"),
    )
    return {"default": out}
