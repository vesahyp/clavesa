"""events_typed for the segment-language check: the shape of the clavesa.dev
events_typed table, with the bl column, built from the captured beacons.

Input `beacons`: one JSON line per beacon, {"q": "<query string of /t.gif>"}.
"""

from urllib.parse import parse_qsl

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import MapType, StringType


def transform(spark, inputs: dict[str, DataFrame]) -> dict[str, DataFrame]:
    parse = F.udf(lambda q: dict(parse_qsl(q or "")), MapType(StringType(), StringType()))
    df = inputs["beacons"].select(parse(F.col("q")).alias("m"))
    out = df.select(
        F.lit("check.example").alias("site"),
        F.col("m")["uid"].alias("uid"),
        F.col("m")["sid"].alias("sid"),
        F.timestamp_millis(F.col("m")["t"].cast("bigint")).alias("event_ts_utc"),
        F.col("m")["e"].alias("e"),
        F.col("m")["sel"].alias("sel"),
        F.col("m")["p"].alias("path"),
        F.col("m")["ref"].alias("ref_host"),
        F.lit("FI").alias("country"),
        F.lit("desktop").alias("device"),
        F.lit(False).alias("is_bot"),
        F.col("m")["bl"].alias("bl"),
    )
    return {"default": out}
