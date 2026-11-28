"""Driver for TestUnityCatalogOSS_CatalogCommits (uc_oss_test.go).

Runs inside the runner image, next to an open-source Unity Catalog server
(0.6.0, authorization off) and a moto S3 server. Two modes, each a fresh
Spark session:

  seed  Through the Unity Catalog connector, creates team.sales.orders, a
        MANAGED table with catalog commits (catalogManaged) on the
        catalog's S3 root, with one commit per day for three days, and
        team.sales.orders_clavesa, an EXTERNAL Delta table with the last
        two days (the shadow).
  read  Runs clavesa's own code (runner/unity_catalog.py open_table,
        compare, bundle_task.UnityTask) with nothing configured up front.

What this proves:
  - The runner image's jars (Delta 4.4.1, UC connector 0.6.0) load and
    work together on Spark 4.0.2: a catalog-managed table is created,
    written and read on S3 through S3A.
  - Delta refuses a path read of such a table, and open_table reads it by
    name instead, registering the connector catalog in the running
    session; a bundle task reads it as a view; the shadow comparison runs
    with it as the existing table.
  - A principal that the privileges answer shows with MODIFY is refused
    before the catalog is registered.
  - Spark's parser splits a backticked name.
  - The SQL of the history copy that `clavesa bundle switch` prints runs
    with a catalog-managed source and an external target, and the
    comparison then passes.

What it does not prove (stand-ins):
  - Sign-in. CLAVESA_DATABRICKS_HOST points at a proxy in this process.
    Its /oidc/v1/token gives a token to any client ID and secret, and the
    OSS server ignores the token. So the test shows that clavesa's REST
    client and the connector both call the OAuth endpoint, not that the
    service principal's secret is checked.
  - Privileges. The OSS server has no effective-permissions answer for a
    principal; the proxy answers it from a list the test sets. A write
    that Unity Catalog rejects for a missing MODIFY is not tested.
  - The history copy. It runs here in Spark through the connector, not in
    Databricks.
  - Credential vending and renewal. The OSS server vends the fixed keys of
    its config, and moto accepts any key.
  - The fallback for a table whose registration does not list the
    feature: unit tests only (test_unity_catalog.py), because the OSS
    server always lists it.
  - A commit that is in the catalog only: the OSS server writes each
    commit to _delta_log/ at once.

Prints one line "RESULT <json>" for the Go test.
"""

from __future__ import annotations

import http.server
import json
import os
import sys
import threading
import types
import urllib.error
import urllib.request

sys.path.insert(0, "/var/task")

from pyspark.sql import SparkSession  # noqa: E402

import spark_conf  # noqa: E402

UC = os.environ["UC_URL"].rstrip("/")
ROOT = "s3://uc-root"
DAYS = ["2026-11-20", "2026-11-21", "2026-11-22"]
SHADOW_FROM = "2026-11-21"


def session(extra: dict[str, str] | None = None):
    b = SparkSession.builder.master("local[2]")
    for k, v in {**spark_conf.clavesa_spark_conf("/tmp/clavesa-warehouse"), **(extra or {})}.items():
        b = b.config(k, v)
    return b.getOrCreate()


def rest(method: str, path: str, body=None):
    req = urllib.request.Request(UC + "/api/2.1/unity-catalog" + path, method=method,
                                 data=json.dumps(body).encode() if body is not None else None)
    req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read() or b"{}")


def seed() -> dict:
    import boto3  # noqa: PLC0415

    boto3.client("s3", endpoint_url=os.environ["CLAVESA_S3_ENDPOINT"], region_name="us-east-1").create_bucket(Bucket="uc-root")
    rest("POST", "/catalogs", {"name": "team", "storage_root": ROOT + "/root"})
    rest("POST", "/schemas", {"name": "sales", "catalog_name": "team"})
    spark = session({
        "spark.sql.catalog.team": "io.unitycatalog.spark.UCSingleCatalog",
        "spark.sql.catalog.team.uri": UC,
        "spark.sql.catalog.team.token": "",
    })
    spark.sql("CREATE TABLE team.sales.orders (id INT, day DATE, amount DOUBLE) USING DELTA "
              "TBLPROPERTIES ('delta.feature.catalogManaged' = 'supported')")
    for i, d in enumerate(DAYS):
        # One commit per day, as a daily Databricks job makes them.
        spark.sql(f"INSERT INTO team.sales.orders VALUES ({2 * i}, DATE'{d}', {i}.25), ({2 * i + 1}, DATE'{d}', {i}.5)")
    spark.sql(f"CREATE TABLE team.sales.orders_clavesa (id INT, day DATE, amount DOUBLE) USING DELTA "
              f"LOCATION '{ROOT}/ext/orders_clavesa'")
    spark.sql(f"INSERT INTO team.sales.orders_clavesa SELECT * FROM team.sales.orders WHERE day >= DATE'{SHADOW_FROM}'")
    t = rest("GET", "/tables/team.sales.orders")
    return {"table_type": t.get("table_type"), "storage_location": t.get("storage_location"),
            "catalog_managed": (t.get("properties") or {}).get("delta.feature.catalogManaged")}


class _Proxy(http.server.BaseHTTPRequestHandler):
    """The Databricks host as clavesa sees it: /oidc/v1/token answers a
    client-credentials sign-in, the rest goes to the UC server."""

    token_calls = 0
    # The OSS server runs with authorization off and has no
    # effective-permissions answer for a principal; the proxy gives the
    # service principal these privileges on every table.
    privileges = ["SELECT"]

    def log_message(self, *_a):
        pass

    def _forward(self):
        n = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(n) if n else None
        if self.path.startswith("/oidc/v1/token"):
            type(self).token_calls += 1
            out = json.dumps({"access_token": "oss-token", "token_type": "Bearer", "expires_in": 3600}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(out)))
            self.end_headers()
            self.wfile.write(out)
            return
        if self.path.startswith("/api/2.1/unity-catalog/effective-permissions/"):
            out = json.dumps({"privilege_assignments": [
                {"principal": "sp-app-id", "privileges": [{"privilege": p} for p in type(self).privileges]}]}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(out)))
            self.end_headers()
            self.wfile.write(out)
            return
        req = urllib.request.Request(UC + self.path, data=body, method=self.command)
        for h in ("Content-Type", "Authorization"):
            if self.headers.get(h):
                req.add_header(h, self.headers[h])
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                status, out, ctype = r.status, r.read(), r.headers.get("Content-Type", "application/json")
        except urllib.error.HTTPError as e:
            status, out, ctype = e.code, e.read(), e.headers.get("Content-Type", "application/json")
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(out)))
        self.end_headers()
        self.wfile.write(out)

    do_GET = do_POST = do_PATCH = do_DELETE = _forward


def read() -> dict:
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Proxy)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    os.environ["CLAVESA_DATABRICKS_HOST"] = f"http://127.0.0.1:{srv.server_address[1]}"
    os.environ["CLAVESA_DATABRICKS_CLIENT_ID"] = "sp-app-id"
    os.environ["CLAVESA_DATABRICKS_CLIENT_SECRET"] = "sp-secret"

    import bundle_task  # noqa: PLC0415
    import unity_catalog as uc  # noqa: PLC0415

    cfg = {"host": os.environ["CLAVESA_DATABRICKS_HOST"], "client_id": "sp-app-id", "catalog": "team", "schema": "sales",
           "publish": True, "lineage": False, "jobs": [], "readers": []}
    client = uc.Client(cfg)
    spark = session()
    out: dict = {}

    location = uc.get_table(client, "team.sales.orders")["storage_location"]
    try:
        spark.read.format("delta").load("s3a://" + location.split("://", 1)[1]).count()
        out["path_read"] = "allowed"
    except Exception as exc:  # noqa: BLE001
        out["path_read"] = "blocked" if uc._PATH_BLOCKED in str(exc) else str(exc).splitlines()[0][:300]

    # A principal that could write the table is refused before the
    # connector catalog is registered (the connector has no read-only mode).
    _Proxy.privileges = ["SELECT", "MODIFY"]
    try:
        uc.open_table(spark, client, "team.sales.orders")
        out["writable_read"] = "allowed"
    except uc.UCError as exc:
        out["writable_read"] = "refused" if "could write it" in str(exc) else str(exc)[:300]
    out["catalog_registered_after_refusal"] = spark.conf.get("spark.sql.catalog.team", None) is not None
    _Proxy.privileges = ["SELECT"]

    # Names as Spark's SQL parser reads them, backticks and all.
    out["parsed_name"] = uc.name_parts(spark, "`te.am`.sales.`or``ders`")
    out["backticked_rows"] = uc.open_table(spark, client, "`team`.`sales`.`orders`")[0].count()

    df, info = uc.open_table(spark, client, "team.sales.orders")
    out["by_name_rows"] = df.count()
    out["by_name"] = bool(info.get("by_name"))
    out["vended_by_clavesa"] = bool(info.get("vended"))

    names = types.SimpleNamespace(uc_reader=None)
    task = bundle_task.UnityTask(spark, names, {}, "t", uc_module=uc, client=client, cfg=cfg)
    view = names.uc_reader(["team", "sales", "orders"])
    out["bundle_view_rows"] = spark.sql(f"SELECT COUNT(*) AS n FROM {view}").collect()[0]["n"]
    del task

    before = uc.compare(spark, client, "team.sales.orders", "team.sales.orders_clavesa", "day", ["amount"])
    out["compare_before"] = {"pass": before["pass"], "status": {p["partition"]: p["status"] for p in before["partitions"]}}

    # The history copy of `clavesa bundle switch` step 1, which a person
    # runs in Databricks: here the connector session stands in for it.
    spark.sql(f"INSERT INTO team.sales.orders_clavesa SELECT * FROM team.sales.orders WHERE day < DATE'{SHADOW_FROM}'")

    after = uc.compare(spark, client, "team.sales.orders", "team.sales.orders_clavesa", "day", ["amount"])
    out["compare_after"] = {"pass": after["pass"], "status": {p["partition"]: p["status"] for p in after["partitions"]},
                            "schema_diff": after["schema_diff"]}
    out["oauth_token_calls"] = _Proxy.token_calls
    out["delta"] = spark.sparkContext._jvm.io.delta.package.VERSION()
    srv.shutdown()
    return out


if __name__ == "__main__":
    result = seed() if sys.argv[1] == "seed" else read()
    print("RESULT " + json.dumps(result), flush=True)
