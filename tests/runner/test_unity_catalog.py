"""Unit tests for runner/unity_catalog.py (ADR-027).

Stdlib only: no Spark, no network. The REST client is replaced by a fake
that records calls and answers from a dict, so the decisions (take over,
refuse a managed table, which lineage edges, which jobs) are tested
without Databricks. The real calls were proven against the test workspace.

Run with: python3 tests/runner/test_unity_catalog.py
"""

from __future__ import annotations

import importlib.util
import io
import os
import sys
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from unittest import mock

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("unity_catalog", str(REPO / "runner" / "unity_catalog.py"))
uc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(uc)


class FakeClient:
    def __init__(self, answers=None, fail=None):
        self.calls = []
        self.answers = answers or {}
        self.fail = fail or {}

    def call(self, method, path, body=None, ok404=False):
        self.calls.append((method, path, body))
        key = (method, path.split("?")[0])
        if key in self.fail:
            raise uc.UCError(self.fail[key])
        if key in self.answers:
            return self.answers[key]
        if ok404:
            return None
        return {}


class FakeSpark:
    """Just enough of SparkSession for prepare()."""

    def __init__(self, exists=False, location=""):
        self.exists = exists
        self.location = location
        self.sql_calls = []

        class _Cat:
            def tableExists(_, _tid):  # noqa: N805
                return self.exists

        self.catalog = _Cat()

    def sql(self, stmt):
        self.sql_calls.append(stmt)
        outer = self

        class _R:
            def collect(_):  # noqa: N805
                return [{"location": outer.location}]

        return _R()


CFG = {"host": "https://dbc-1.cloud.databricks.com", "client_id": "app", "catalog": "cat",
       "schema": "orders", "publish": True, "lineage": True, "jobs": []}
TABLES = "/api/2.1/unity-catalog/tables/"


class ConfigTest(unittest.TestCase):
    def test_not_connected(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertIsNone(uc.config())

    def test_local_warehouse_is_refused(self):
        env = {"CLAVESA_DATABRICKS_HOST": "https://h", "CLAVESA_WAREHOUSE": "/ws/.clavesa/warehouse"}
        with mock.patch.dict(os.environ, env, clear=True), redirect_stderr(io.StringIO()) as err:
            self.assertIsNone(uc.config())
        self.assertIn("warehouse is local", err.getvalue())

    def test_cloud(self):
        env = {"CLAVESA_DATABRICKS_HOST": "https://h/", "CLAVESA_WAREHOUSE": "s3://b/p/_warehouse/",
               "CLAVESA_UC_CATALOG": "cat", "CLAVESA_UC_SCHEMA": "orders", "CLAVESA_UC_LINEAGE": "false",
               "CLAVESA_DATABRICKS_JOBS": "[12, 34]"}
        with mock.patch.dict(os.environ, env, clear=True):
            cfg = uc.config()
        self.assertEqual(cfg["host"], "https://h")
        self.assertTrue(cfg["publish"])
        self.assertFalse(cfg["lineage"])
        self.assertEqual(cfg["jobs"], [12, 34])


class NamesTest(unittest.TestCase):
    def test_full_name(self):
        self.assertEqual(uc.full_name(CFG, "clavesa_ws__orders.daily"), "cat.orders.daily")

    def test_s3_uri(self):
        self.assertEqual(uc.s3_uri("s3a://b/k"), "s3://b/k")
        self.assertEqual(uc.s3_uri("s3://b/k"), "s3://b/k")

    def test_explorer_url(self):
        self.assertEqual(uc.explorer_url(CFG, "cat.orders.daily"),
                         "https://dbc-1.cloud.databricks.com/explore/data/cat/orders/daily")


class PrepareTest(unittest.TestCase):
    def test_new_table(self):
        ctx = uc.prepare(FakeClient(), CFG, FakeSpark(), "db.daily")
        self.assertEqual(ctx, {"full_name": "cat.orders.daily", "state": "new"})

    def test_managed_table_is_refused(self):
        client = FakeClient({("GET", TABLES + "cat.orders.daily"): {"table_type": "MANAGED", "data_source_format": "DELTA"}})
        with self.assertRaises(uc.UCError) as cm:
            uc.prepare(client, CFG, FakeSpark(), "db.daily")
        self.assertIn("only write external Delta tables", str(cm.exception))

    def test_external_table_is_taken_over(self):
        client = FakeClient({("GET", TABLES + "cat.orders.daily"): {
            "table_type": "EXTERNAL", "data_source_format": "DELTA",
            "storage_location": "s3://team-bucket/sales/daily", "columns": [{"name": "a", "type_text": "int"}]}})
        spark = FakeSpark(exists=False)
        with redirect_stderr(io.StringIO()):
            ctx = uc.prepare(client, CFG, spark, "db.daily")
        self.assertEqual(ctx["state"], "external")
        # The owner marker is looked for in the Delta log first (Unity
        # Catalog had none), then the Glue table is pointed at the folder.
        self.assertEqual(spark.sql_calls, [
            "DESCRIBE DETAIL delta.`s3a://team-bucket/sales/daily`",
            "CREATE TABLE db.daily USING DELTA LOCATION 's3://team-bucket/sales/daily'",
        ])

    def test_external_table_elsewhere_in_glue_is_refused(self):
        client = FakeClient({("GET", TABLES + "cat.orders.daily"): {
            "table_type": "EXTERNAL", "data_source_format": "DELTA", "storage_location": "s3://team-bucket/sales/daily"}})
        spark = FakeSpark(exists=True, location="s3a://clavesa-bucket/orders/_warehouse/x")
        with self.assertRaises(uc.UCError) as cm:
            uc.prepare(client, CFG, spark, "db.daily")
        self.assertIn("pipeline reset", str(cm.exception))

    def test_table_of_another_pipeline_is_refused(self):
        client = FakeClient({("GET", TABLES + "cat.orders.daily"): {
            "table_type": "EXTERNAL", "data_source_format": "DELTA", "storage_location": "s3://b/x",
            "properties": {"clavesa.pipeline": "other"}}})
        with mock.patch.dict(os.environ, {"CLAVESA_PIPELINE": "orders"}), self.assertRaises(uc.UCError) as cm:
            uc.prepare(client, CFG, FakeSpark(), "db.daily")
        self.assertIn("two pipelines may not write one table", str(cm.exception))

    def test_bundle_job_owner_spans_targets_and_the_v2_25_0_name(self):
        """A table a bundle job wrote under v2.25.0 (pipeline <bundle>_<job>)
        or under another target of the same job is the job's own table."""
        client = FakeClient({("GET", TABLES + "cat.orders.daily"): {
            "table_type": "EXTERNAL", "data_source_format": "DELTA", "storage_location": "s3://b/x",
            "properties": {"clavesa.pipeline": "default_sql_default_sql_sql_job"}}})
        owner = uc.bundle_job_owner("default_sql", "default_sql_sql_job")
        env = {"CLAVESA_PIPELINE": "default_sql_aws_default_sql_sql_job"}
        with mock.patch.dict(os.environ, env), redirect_stderr(io.StringIO()):
            ctx = uc.prepare(client, CFG, FakeSpark(), "db.daily", {"owner": owner})
        self.assertEqual(ctx["owner"], "default_sql_default_sql_sql_job")
        # Another job's table is still refused.
        with mock.patch.dict(os.environ, env), self.assertRaises(uc.UCError):
            uc.prepare(client, CFG, FakeSpark(), "db.daily", {"owner": uc.bundle_job_owner("default_sql", "other")})

    def test_new_table_is_registered_and_marked_with_the_owner(self):
        client = FakeClient()
        class _Spark(MarkDeltaTest._Spark):
            def sql(self, stmt):
                self.stmts.append(stmt)

                class _R:
                    def collect(_):  # noqa: N805
                        return [{"properties": {}, "location": "s3a://b/t"}]

                return _R()

            def table(self, _t):
                return type("T", (), {"schema": None})()

        spark = _Spark({})
        with mock.patch.dict(os.environ, {"CLAVESA_PIPELINE": "b_aws_j", "CLAVESA_NODE": "n"}), \
                mock.patch.object(uc, "columns_from_schema", return_value=[]), \
                mock.patch.object(uc, "grant_readers"), redirect_stderr(io.StringIO()):
            uc.publish(client, CFG, spark, "db.t", {"full_name": "cat.orders.t", "state": "new", "owner": "b_j"})
        self.assertIn("'clavesa.pipeline' = 'b_j'", spark.stmts[1])
        reg = [c for c in client.calls if c[0] == "POST" and c[1] == "/api/2.1/unity-catalog/tables"][0]
        self.assertEqual(reg[2]["properties"]["clavesa.pipeline"], "b_j")



class OutputNameTest(unittest.TestCase):
    def test_unity_catalog_table_forms(self):
        self.assertEqual(uc.full_name(CFG, "db.daily", "a.b.c"), "a.b.c")
        self.assertEqual(uc.full_name(CFG, "db.daily", "sales.daily_orders"), "cat.sales.daily_orders")
        self.assertEqual(uc.full_name(CFG, "db.daily", "daily_orders_clavesa"), "cat.orders.daily_orders_clavesa")
        self.assertEqual(uc.full_name(CFG, "db.daily", ""), "cat.orders.daily")


class SwitchSafetyTest(unittest.TestCase):
    """ADR-027: the paused-step check, the replace guard, uc_location, readers."""

    JOB = "/api/2.1/jobs/get"
    RUNS = "/api/2.1/jobs/runs/list"

    def test_paused_job_passes(self):
        client = FakeClient({
            ("GET", self.JOB): {"settings": {"name": "orders", "schedule": {"quartz_cron_expression": "0 0 3 * * ?", "pause_status": "PAUSED"}}},
            ("GET", self.RUNS): {"runs": []}})
        with redirect_stderr(io.StringIO()):
            ctx = uc.prepare(client, CFG, FakeSpark(), "db.daily", {"replaces_job": 7, "uc_table": "a.b.c"})
        self.assertEqual(ctx["full_name"], "a.b.c")

    def test_unpaused_schedule_is_refused_before_any_table_call(self):
        client = FakeClient({("GET", self.JOB): {"settings": {"name": "orders", "schedule": {"quartz_cron_expression": "x"}}}})
        with self.assertRaises(uc.UCError) as cm:
            uc.prepare(client, CFG, FakeSpark(), "db.daily", {"replaces_job": 7})
        self.assertIn("unpaused schedule", str(cm.exception))
        self.assertFalse(any(TABLES in c[1] for c in client.calls))

    def test_active_run_is_refused(self):
        client = FakeClient({
            ("GET", self.JOB): {"settings": {"name": "orders"}},
            ("GET", self.RUNS): {"runs": [{"run_id": 99}]}})
        with self.assertRaises(uc.UCError) as cm:
            uc.check_step_paused(client, 7, "a.b.c")
        self.assertIn("active runs [99]", str(cm.exception))

    def test_missing_job_is_refused(self):
        with self.assertRaises(uc.UCError) as cm:
            uc.check_step_paused(FakeClient(), 7, "a.b.c")
        self.assertIn("does not exist", str(cm.exception))

    def test_replace_on_a_partitioned_foreign_table_is_refused(self):
        client = FakeClient({("GET", TABLES + "cat.orders.daily"): {
            "table_type": "EXTERNAL", "data_source_format": "DELTA", "storage_location": "s3://team/daily",
            "columns": [{"name": "day", "type_text": "string", "partition_index": 0}]}})
        with self.assertRaises(uc.UCError) as cm:
            uc.prepare(client, CFG, FakeSpark(), "db.daily", {"mode": "replace"})
        self.assertIn("replace_partitions", str(cm.exception))
        with redirect_stderr(io.StringIO()):
            ctx = uc.prepare(client, CFG, FakeSpark(), "db.daily", {"mode": "replace_partitions"})
        self.assertEqual(ctx["state"], "external")

    def test_new_table_at_uc_location(self):
        ctx = uc.prepare(FakeClient(), CFG, FakeSpark(), "db.daily", {"uc_location": "s3a://team/clavesa/daily/"})
        self.assertEqual(ctx["create_location"], "s3://team/clavesa/daily")

    def test_new_table_already_elsewhere_is_refused(self):
        spark = FakeSpark(exists=True, location="s3a://clavesa/orders/_warehouse/daily")
        with self.assertRaises(uc.UCError):
            uc.prepare(FakeClient(), CFG, spark, "db.daily", {"uc_location": "s3://team/clavesa/daily"})

    def test_readers_get_select(self):
        client = FakeClient()
        uc.grant_readers(client, {**CFG, "readers": ["analysts"]}, "a.b.c")
        self.assertEqual(client.calls, [("PATCH", "/api/2.1/unity-catalog/permissions/table/a.b.c",
                                         {"changes": [{"principal": "analysts", "add": ["SELECT"]}]})])
        client = FakeClient()
        uc.grant_readers(client, CFG, "a.b.c")
        self.assertEqual(client.calls, [])

class DeltaLogOwnerTest(unittest.TestCase):
    def test_marker_only_in_the_delta_log_still_guards(self):
        """After a Databricks write, Unity Catalog has no clavesa.pipeline;
        the Delta log's marker still refuses a second pipeline."""
        client = FakeClient({("GET", TABLES + "cat.orders.daily"): {
            "table_type": "EXTERNAL", "data_source_format": "DELTA", "storage_location": "s3://b/x"}})

        class _Spark(FakeSpark):
            def sql(self, stmt):
                self.sql_calls.append(stmt)

                class _R:
                    def collect(_):  # noqa: N805
                        return [{"properties": {"clavesa.pipeline": "other"}, "location": ""}]

                return _R()

        with mock.patch.dict(os.environ, {"CLAVESA_PIPELINE": "orders"}), self.assertRaises(uc.UCError) as cm:
            uc.prepare(client, CFG, _Spark(), "db.daily", {"mode": "replace_partitions"})
        self.assertIn("'other'", str(cm.exception))


class MarkDeltaTest(unittest.TestCase):
    """The ownership marker lives in the Delta log, so it survives Unity
    Catalog re-reading properties after a Databricks write."""

    class _Spark:
        def __init__(self, props):
            self.props, self.stmts = props, []

        def sql(self, stmt):
            self.stmts.append(stmt)
            props = self.props

            class _R:
                def collect(_):  # noqa: N805
                    return [{"properties": props}]

            return _R()

    def test_sets_missing_marker(self):
        spark = self._Spark({"delta.minWriterVersion": "7"})
        with mock.patch.dict(os.environ, {"CLAVESA_PIPELINE": "uc_events", "CLAVESA_NODE": "daily_events"}):
            uc.mark_delta(spark, "db.t")
        self.assertEqual(spark.stmts[-1], "ALTER TABLE db.t SET TBLPROPERTIES ('clavesa.pipeline' = 'uc_events', 'clavesa.node' = 'daily_events')")

    def test_no_commit_when_present(self):
        spark = self._Spark({"clavesa.pipeline": "uc_events", "clavesa.node": "daily_events"})
        with mock.patch.dict(os.environ, {"CLAVESA_PIPELINE": "uc_events", "CLAVESA_NODE": "daily_events"}):
            uc.mark_delta(spark, "db.t")
        self.assertEqual(len(spark.stmts), 1)  # only the DESCRIBE DETAIL


class ReadTest(unittest.TestCase):
    def test_vend_read(self):
        client = FakeClient({("POST", "/api/2.1/unity-catalog/temporary-table-credentials"): {
            "aws_temp_credentials": {"access_key_id": "AK", "secret_access_key": "SK", "session_token": "T"}}})
        aws = uc.vend_read(client, {"table_id": "tid", "full_name": "a.b.c"})
        self.assertEqual(aws["access_key_id"], "AK")
        self.assertEqual(client.calls[0][2], {"table_id": "tid", "operation": "READ"})

    def test_missing_table(self):
        with self.assertRaises(uc.UCError):
            uc.get_table(FakeClient(), "a.b.c")

    def test_bucket_of(self):
        self.assertEqual(uc.bucket_of("s3a://team-bucket/x/y"), "team-bucket")

    def test_uc_table_input_links_as_a_table(self):
        endpoint, label = uc._input_endpoint(FakeClient(), CFG, "orders", {"kind": "uc_table", "table": "a.b.c"})
        self.assertEqual(endpoint, {"table": {"name": "a.b.c"}})


class CatalogCommitsReadTest(unittest.TestCase):
    """A table with catalog commits is read by name through the Unity
    Catalog connector, never by path (Delta refuses that, and the newest
    commits can be in the catalog only)."""

    class _Conf:
        def __init__(self, preset=None):
            self.vals = dict(preset or {})

        def get(self, k, default=None):
            return self.vals.get(k, default)

        def set(self, k, v):
            self.vals[k] = v

    class _Spark:
        def __init__(self, conf, path_error=""):
            self.conf = conf
            self.tables = []
            self.loads = []
            self.path_error = path_error
            outer = self

            class _Reader:
                def format(self, _f):
                    return self

                def load(self, path):
                    outer.loads.append(path)
                    if outer.path_error:
                        raise RuntimeError(outer.path_error)
                    return "df-by-path"

            self.read = _Reader()

        def table(self, ident):
            self.tables.append(ident)
            return "df-by-name"

    class _Client(FakeClient):
        host = "https://dbc-1.cloud.databricks.com"
        client_id = "sp-app-id"

        def secret(self):
            return "sp-secret"

    def _table(self, props, ttype="MANAGED"):
        return {("GET", TABLES + "team.sales.orders"): {
            "full_name": "team.sales.orders", "catalog_name": "team", "schema_name": "sales", "name": "orders",
            "table_type": ttype, "data_source_format": "DELTA", "table_id": "tid",
            "storage_location": "s3://dbx-root/tables/tid", "properties": props}}

    def test_catalog_managed(self):
        self.assertTrue(uc.catalog_managed({"properties": {"delta.feature.catalogManaged": "supported"}}))
        self.assertTrue(uc.catalog_managed({"properties": {"delta.feature.catalogOwned-preview": "supported"}}))
        self.assertFalse(uc.catalog_managed({"properties": {"delta.feature.deletionVectors": "supported"}}))
        self.assertFalse(uc.catalog_managed({}))

    def test_read_by_name_registers_the_catalog(self):
        conf = self._Conf()
        spark = self._Spark(conf)
        client = self._Client(self._table({"delta.feature.catalogManaged": "supported"}))
        with redirect_stderr(io.StringIO()):
            df, info = uc.open_table(spark, client, "team.sales.orders")
        self.assertEqual(df, "df-by-name")
        self.assertEqual(spark.tables, ["`team`.`sales`.`orders`"])
        self.assertEqual(spark.loads, [])
        self.assertFalse(info["vended"])
        self.assertEqual(conf.vals["spark.sql.catalog.team"], uc.UC_SPARK_CATALOG)
        self.assertEqual(conf.vals["spark.sql.catalog.team.uri"], "https://dbc-1.cloud.databricks.com")
        self.assertEqual(conf.vals["spark.sql.catalog.team.auth.type"], "oauth")
        self.assertEqual(conf.vals["spark.sql.catalog.team.auth.oauth.uri"], "https://dbc-1.cloud.databricks.com/oidc/v1/token")
        self.assertEqual(conf.vals["spark.sql.catalog.team.auth.oauth.clientId"], "sp-app-id")
        # No credential vending call by clavesa: the connector vends.
        self.assertFalse(any("temporary-table-credentials" in c[1] for c in client.calls))

    def test_name_parts(self):
        # From the registration when it names them; a plain dotted name
        # needs no parser (Spark's parser is tested in the Docker test).
        self.assertEqual(uc.name_parts(None, "x.y.z", {"catalog_name": "a", "schema_name": "b", "name": "c"}), ["a", "b", "c"])
        self.assertEqual(uc.name_parts(None, "a.b.c", {"catalog_name": "a"}), ["a", "b", "c"])

    def test_catalog_name_in_use_is_refused(self):
        spark = self._Spark(self._Conf({"spark.sql.catalog.team": "some.other.Catalog"}))
        client = self._Client(self._table({"delta.feature.catalogManaged": "supported"}))
        with self.assertRaises(uc.UCError), redirect_stderr(io.StringIO()):
            uc.open_table(spark, client, "team.sales.orders")

    def test_second_read_reuses_a_matching_catalog(self):
        conf = self._Conf()
        spark = self._Spark(conf)
        client = self._Client(self._table({"delta.feature.catalogManaged": "supported"}))
        with redirect_stderr(io.StringIO()):
            uc.open_table(spark, client, "team.sales.orders")
            uc.open_table(spark, client, "team.sales.orders")
        self.assertEqual(len(spark.tables), 2)

    def test_warm_session_with_another_connection_is_refused(self):
        # A warm runner's Spark session keeps the catalog it made first;
        # setting the conf again would not reach it.
        for k, other in (("uri", "https://dbc-OLD.cloud.databricks.com"), ("auth.oauth.clientId", "old-sp")):
            conf = self._Conf()
            spark = self._Spark(conf)
            client = self._Client(self._table({"delta.feature.catalogManaged": "supported"}))
            with redirect_stderr(io.StringIO()):
                uc.open_table(spark, client, "team.sales.orders")
            conf.vals["spark.sql.catalog.team." + k] = other
            with self.assertRaises(uc.UCError) as cm, redirect_stderr(io.StringIO()):
                uc.open_table(spark, client, "team.sales.orders")
            self.assertIn(other, str(cm.exception))
            self.assertEqual(conf.vals["spark.sql.catalog.team." + k], other)  # not overwritten

    PERMS = "/api/2.1/unity-catalog/effective-permissions/table/team.sales.orders"

    def _refused(self, answers=None, fail=None, owner=""):
        conf = self._Conf()
        spark = self._Spark(conf)
        table = self._table({"delta.feature.catalogManaged": "supported"})
        if owner:
            next(iter(table.values()))["owner"] = owner
        client = self._Client({**table, **(answers or {})}, fail=fail)
        with self.assertRaises(uc.UCError) as cm, redirect_stderr(io.StringIO()):
            uc.open_table(spark, client, "team.sales.orders")
        # Refused before the catalog is registered and before any read.
        self.assertNotIn("spark.sql.catalog.team", conf.vals)
        self.assertEqual(spark.tables, [])
        return str(cm.exception)

    def test_writable_table_is_refused(self):
        # The connector has no read-only mode, so a principal that could
        # write the table must not read it through the connector.
        for priv in ("MODIFY", "ALL_PRIVILEGES"):
            msg = self._refused({("GET", self.PERMS): {"privilege_assignments": [
                {"privileges": [{"privilege": "SELECT"}, {"privilege": priv}]}]}})
            self.assertIn(priv, msg)
            self.assertIn("REVOKE MODIFY ON TABLE `team`.`sales`.`orders` FROM `sp-app-id`;", msg)

    def test_owned_table_is_refused(self):
        self.assertIn("owns it", self._refused(owner="sp-app-id"))

    def test_unreadable_privileges_refuse_the_read(self):
        msg = self._refused(fail={("GET", self.PERMS): "HTTP 403: PERMISSION_DENIED"})
        self.assertIn("cannot read the service principal's privileges", msg)

    def test_privileges_are_asked_for_the_service_principal(self):
        spark = self._Spark(self._Conf())
        client = self._Client(self._table({"delta.feature.catalogManaged": "supported"}))
        with redirect_stderr(io.StringIO()):
            uc.open_table(spark, client, "team.sales.orders")
        self.assertIn(("GET", self.PERMS + "?principal=sp-app-id", None), client.calls)

    def test_other_managed_table_stays_on_vended_path_read(self):
        spark = self._Spark(self._Conf())
        client = self._Client({**self._table({"delta.feature.deletionVectors": "supported"}),
                               ("POST", "/api/2.1/unity-catalog/temporary-table-credentials"): {
                                   "aws_temp_credentials": {"access_key_id": "AK", "secret_access_key": "SK"}}})
        with mock.patch.object(uc, "set_bucket_credentials") as setc, redirect_stderr(io.StringIO()):
            df, info = uc.open_table(spark, client, "team.sales.orders")
        self.assertEqual(df, "df-by-path")
        self.assertEqual(spark.loads, ["s3a://dbx-root/tables/tid"])
        self.assertTrue(info["vended"])
        setc.assert_called_once()

    def test_path_blocked_falls_back_to_by_name(self):
        # The registration did not list the feature; Delta found it in the log.
        spark = self._Spark(self._Conf(), path_error="[DELTA_PATH_BASED_ACCESS_TO_CATALOG_MANAGED_TABLE_BLOCKED] ...")
        client = self._Client({**self._table({}),
                               ("POST", "/api/2.1/unity-catalog/temporary-table-credentials"): {
                                   "aws_temp_credentials": {"access_key_id": "AK", "secret_access_key": "SK"}}})
        with mock.patch.object(uc, "set_bucket_credentials") as setc, redirect_stderr(io.StringIO()):
            df, info = uc.open_table(spark, client, "team.sales.orders")
        self.assertEqual(df, "df-by-name")
        self.assertFalse(info["vended"])
        self.assertEqual(setc.call_args_list[-1].args[2], None)  # vended credentials taken back

    def test_other_path_errors_are_raised(self):
        spark = self._Spark(self._Conf(), path_error="DELTA_TABLE_NOT_FOUND")
        client = self._Client(self._table({}, ttype="EXTERNAL"))
        with self.assertRaises(RuntimeError), redirect_stderr(io.StringIO()):
            uc.open_table(spark, client, "team.sales.orders")


class LineageTest(unittest.TestCase):
    def test_edges_go_through_the_step(self):
        client = FakeClient({("GET", TABLES + "cat.orders.raw"): {"name": "raw"}})
        inputs = {
            "src": {"kind": "http", "url": "https://example.com/o.parquet"},
            "up": "clavesa_ws__orders.raw",
        }
        env = {"CLAVESA_PIPELINE": "orders", "CLAVESA_NODE": "daily"}
        with mock.patch.dict(os.environ, env), redirect_stderr(io.StringIO()):
            uc.push_lineage(client, CFG, inputs, "cat.orders.daily", ["a", "b"])
        edges = [c[2] for c in client.calls if c[1] == "/api/2.0/lineage-tracking/external-lineage"]
        step = {"external_metadata": {"name": "clavesa_orders_daily"}}
        self.assertIn(step, [e["source"] for e in edges])
        targets = [(e["source"], e["target"]) for e in edges]
        self.assertIn((step, {"table": {"name": "cat.orders.daily"}}), targets)
        self.assertIn(({"table": {"name": "cat.orders.raw"}}, step), targets)
        self.assertIn(({"external_metadata": {"name": "clavesa_orders_in_src"}}, step), targets)
        # Every edge has an external metadata object on one side (P0).
        for src, tgt in targets:
            self.assertTrue("external_metadata" in src or "external_metadata" in tgt)

    def test_existing_metadata_is_updated(self):
        client = FakeClient(fail={("POST", "/api/2.0/lineage-tracking/external-metadata"): "HTTP 409: ALREADY_EXISTS"})
        with mock.patch.dict(os.environ, {"CLAVESA_PIPELINE": "p", "CLAVESA_NODE": "n"}), redirect_stderr(io.StringIO()):
            uc.push_lineage(client, CFG, {}, "cat.orders.daily", ["a"])
        self.assertTrue(any(c[0] == "PATCH" for c in client.calls))


class JobsTest(unittest.TestCase):
    def test_start_jobs(self):
        client = FakeClient({
            ("POST", "/api/2.1/jobs/run-now"): {"run_id": 77},
            ("GET", "/api/2.1/jobs/runs/get"): {"run_page_url": "https://h/jobs/1/runs/77"},
        })
        with redirect_stderr(io.StringIO()):
            got = uc.start_jobs(client, {**CFG, "jobs": [1]})
        self.assertEqual(got, [{"job_id": 1, "run_id": 77, "run_page_url": "https://h/jobs/1/runs/77"}])

    def test_a_job_that_fails_to_start_is_recorded(self):
        client = FakeClient(fail={("POST", "/api/2.1/jobs/run-now"): "HTTP 403: no permission"})
        with redirect_stderr(io.StringIO()):
            got = uc.start_jobs(client, {**CFG, "jobs": [1]})
        self.assertIn("403", got[0]["error"])


if __name__ == "__main__":
    unittest.main()
