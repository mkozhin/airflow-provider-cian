from __future__ import annotations

import csv
import json
import os
import sys
from datetime import datetime
from unittest.mock import MagicMock, patch

import pytest
from airflow.exceptions import AirflowException
from airflow.models import DAG, Connection

from airflow_provider_cian.accounts import Account
from airflow_provider_cian.operators.builder_reports import (
    CianBuilderReportsOperator,
    _CSV_FIELDS,
    _SNAPSHOT_FIELD,
)

_UNUSABLE_DAG_IDS = [".", "..", "dag_a\n"]


def _make_operator(
    tmp_dir: str,
    output_format: str = "json",
    add_snapshot_ts: bool = False,
    **kwargs,
) -> CianBuilderReportsOperator:
    return CianBuilderReportsOperator(
        task_id="test_collect",
        cian_conn_id="cian_test",
        date="2024-01-15",
        base_dir=tmp_dir,
        output_format=output_format,
        add_snapshot_ts=add_snapshot_ts,
        **kwargs,
    )


def _make_dag(dag_id: str) -> DAG:
    return DAG(dag_id, schedule=None, start_date=datetime(2024, 1, 1))


def _make_context(run_id: str = "scheduled__2024-01-15T00:00:00+00:00") -> dict:
    dag_run = MagicMock()
    dag_run.start_date = datetime(2024, 1, 15, 12, 0, 0)
    return {"run_id": run_id, "dag_run": dag_run}


def _sample_records() -> list[dict]:
    return [
        {
            "id": 1,
            "newbuildingId": 10,
            "date": "2024-01-15T10:43:22",
            "actionType": "call",
            "searcherPhone": "+79001112233",
            "searcherCtPhone": "+74951112233",
            "builderUserCtPhone": "+79001112234",
            "builderUserPhone": "+79001112235",
            "builderSipUri": "sip:100@example.com",
            "callDuration": 120,
            "tariffPrice": 50,
            "auctionBet": 10,
            "cashbackSpent": 0,
            "billingPrice": 50,
            "hasClaim": False,
        },
        {
            "id": 2,
            "newbuildingId": 10,
            "date": "2024-01-15T22:00:00",
            "actionType": "call",
            "searcherPhone": "+79009998877",
            "searcherCtPhone": None,
            "builderUserCtPhone": None,
            "builderUserPhone": "+79001112235",
            "builderSipUri": None,
            "callDuration": 0,
            "tariffPrice": 50,
            "auctionBet": 10,
            "cashbackSpent": 0,
            "billingPrice": 0,
            "hasClaim": False,
        },
    ]


def _make_hook_mock(records: list[dict], name_map: dict[int, str] | None = None) -> MagicMock:
    hook = MagicMock()
    hook.get_builder_reports.return_value = records
    if name_map:
        hook.get_newbuilding_name.side_effect = lambda nid: name_map[nid]
    else:
        hook.get_newbuilding_name.return_value = "ЖК Тест"
    return hook


class TestBuildPath:
    def test_sanitizes_run_id(self, tmp_path):
        op = _make_operator(str(tmp_path))
        path = op._build_path("scheduled__2024-01-15T00:00:00+00:00", "msk")
        assert "+" not in path

    def test_json_extension(self, tmp_path):
        op = _make_operator(str(tmp_path), "json")
        path = op._build_path("run-1", "msk")
        assert path.endswith(".json")

    def test_csv_extension(self, tmp_path):
        op = _make_operator(str(tmp_path), "csv")
        path = op._build_path("run-1", "msk")
        assert path.endswith(".csv")

    def test_different_run_ids_give_different_dirs(self, tmp_path):
        op = _make_operator(str(tmp_path))
        path1 = op._build_path("run-1", "msk")
        path2 = op._build_path("run-2", "msk")
        assert os.path.dirname(path1) != os.path.dirname(path2)

    def test_path_segments(self, tmp_path):
        op = _make_operator(str(tmp_path), dag=_make_dag("dag_a"))
        path = op._build_path("manual__2026-01-01T05:40:00.123+00:00", "msk")
        assert os.path.relpath(path, tmp_path).split(os.sep) == [
            "dag_a",
            "msk",
            "manual__2026-01-01T05_40_00_123_00_00",
            "2024-01-15.json",
        ]

    def test_dots_in_dag_id_are_kept(self, tmp_path):
        dotted = _make_operator(str(tmp_path), dag=_make_dag("a.b"))
        underscored = _make_operator(str(tmp_path), dag=_make_dag("a_b"))
        path1 = dotted._build_path("run-1", "msk")
        path2 = underscored._build_path("run-1", "msk")
        assert os.path.dirname(path1) != os.path.dirname(path2)
        assert os.path.relpath(path1, tmp_path).split(os.sep)[0] == "a.b"

    def test_operator_without_dag_uses_sanitized_adhoc_id(self, tmp_path):
        op = _make_operator(str(tmp_path), owner="a b/c")
        path = op._build_path("run-1", "msk")
        assert os.path.relpath(path, tmp_path).split(os.sep)[0] == "adhoc_a_b_c"

    @pytest.mark.parametrize("dag_id", _UNUSABLE_DAG_IDS)
    def test_unusable_dag_id_raises(self, tmp_path, dag_id):
        op = _make_operator(str(tmp_path), dag=_make_dag(dag_id))
        with pytest.raises(AirflowException, match="dag_id"):
            op._build_path("run-1", "msk")


class TestEnrich:
    def test_is_targeted_true_when_billing_positive(self, tmp_path):
        op = _make_operator(str(tmp_path))
        records = [{"id": 1, "newbuildingId": 10, "billingPrice": 50, "date": "2024-01-15T10:00:00"}]
        hook = _make_hook_mock([])
        enriched = op._enrich(records, hook, "msk")
        assert enriched[0]["is_targeted"] is True

    def test_is_targeted_false_when_billing_zero(self, tmp_path):
        op = _make_operator(str(tmp_path))
        records = [{"id": 1, "newbuildingId": 10, "billingPrice": 0, "date": "2024-01-15T10:00:00"}]
        hook = _make_hook_mock([])
        enriched = op._enrich(records, hook, "msk")
        assert enriched[0]["is_targeted"] is False

    def test_cache_minimises_api_calls(self, tmp_path):
        op = _make_operator(str(tmp_path))
        records = [
            {"id": 1, "newbuildingId": 10, "billingPrice": 0, "date": "2024-01-15T10:00:00"},
            {"id": 2, "newbuildingId": 10, "billingPrice": 0, "date": "2024-01-15T11:00:00"},
            {"id": 3, "newbuildingId": 20, "billingPrice": 0, "date": "2024-01-15T12:00:00"},
        ]
        hook = _make_hook_mock([], {10: "ЖК А", 20: "ЖК Б"})
        op._enrich(records, hook, "msk")
        assert hook.get_newbuilding_name.call_count == 2

    def test_newbuilding_name_populated(self, tmp_path):
        op = _make_operator(str(tmp_path))
        records = [{"id": 1, "newbuildingId": 10, "billingPrice": 0, "date": "2024-01-15T10:00:00"}]
        hook = _make_hook_mock([], {10: "ЖК Речной"})
        enriched = op._enrich(records, hook, "msk")
        assert enriched[0]["newbuilding_name"] == "ЖК Речной"

    def test_datetime_without_timezone_gets_msk_offset(self, tmp_path):
        op = _make_operator(str(tmp_path))
        records = [{"id": 1, "newbuildingId": 10, "billingPrice": 0, "date": "2026-06-03T10:43:22"}]
        hook = _make_hook_mock([])
        enriched = op._enrich(records, hook, "msk")
        assert enriched[0]["datetime"] == "2026-06-03T10:43:22+03:00"
        assert enriched[0]["date"] == "2024-01-15"

    def test_datetime_with_existing_msk_offset_unchanged(self, tmp_path):
        op = _make_operator(str(tmp_path))
        records = [{"id": 1, "newbuildingId": 10, "billingPrice": 0, "date": "2026-06-03T10:43:22+03:00"}]
        hook = _make_hook_mock([])
        enriched = op._enrich(records, hook, "msk")
        assert enriched[0]["datetime"] == "2026-06-03T10:43:22+03:00"
        assert enriched[0]["date"] == "2024-01-15"

    def test_datetime_with_non_msk_offset_converted_to_msk(self, tmp_path):
        # UTC +00:00 → converted to MSK +03:00; date field is always the operator date
        op = _make_operator(str(tmp_path))
        records = [{"id": 1, "newbuildingId": 10, "billingPrice": 0, "date": "2026-06-03T00:30:00+00:00"}]
        hook = _make_hook_mock([])
        enriched = op._enrich(records, hook, "msk")
        assert enriched[0]["datetime"] == "2026-06-03T03:30:00+03:00"
        assert enriched[0]["date"] == "2024-01-15"

    def test_datetime_midnight_boundary_utc_vs_msk(self, tmp_path):
        # 2026-06-02T23:30:00+00:00 = 2026-06-03T02:30:00+03:00
        # date must be operator date "2024-01-15", not the MSK date from the timestamp
        op = _make_operator(str(tmp_path))
        records = [{"id": 1, "newbuildingId": 10, "billingPrice": 0, "date": "2026-06-02T23:30:00+00:00"}]
        hook = _make_hook_mock([])
        enriched = op._enrich(records, hook, "msk")
        assert enriched[0]["datetime"] == "2026-06-03T02:30:00+03:00"
        assert enriched[0]["date"] == "2024-01-15"

    def test_date_field_is_operator_date_not_msk_date(self, tmp_path):
        # Late UTC timestamp rolls over to next MSK day; date field must stay as operator date
        op = _make_operator(str(tmp_path))  # date="2024-01-15"
        records = [{"id": 1, "newbuildingId": 10, "billingPrice": 0, "date": "2024-01-15T23:30:00+00:00"}]
        hook = _make_hook_mock([])
        enriched = op._enrich(records, hook, "msk")
        # MSK datetime would be 2024-01-16T02:30:00+03:00, but date must remain "2024-01-15"
        assert enriched[0]["datetime"] == "2024-01-16T02:30:00+03:00"
        assert enriched[0]["date"] == "2024-01-15"

    @pytest.mark.parametrize(
        "raw_date,expected",
        [
            # 1..7 fraction digits — fromisoformat() before 3.11 accepts only 3 or 6
            ("2026-06-03T10:43:22.1+03:00", "2026-06-03T10:43:22+03:00"),
            ("2026-06-03T10:43:22.12+03:00", "2026-06-03T10:43:22+03:00"),
            ("2026-06-03T10:43:22.123+03:00", "2026-06-03T10:43:22+03:00"),
            ("2026-06-03T10:43:22.1234+03:00", "2026-06-03T10:43:22+03:00"),
            ("2026-06-03T10:43:22.12345+03:00", "2026-06-03T10:43:22+03:00"),
            ("2026-06-03T10:43:22.123456+03:00", "2026-06-03T10:43:22+03:00"),
            ("2026-06-03T10:43:22.1234567+03:00", "2026-06-03T10:43:22+03:00"),
            # the exact value that killed a prod task: DAG `osnova_cian`, run
            # `scheduled__2026-07-23T02:20:00+00:00`, task `cabinet_100986436.collect`
            ("2026-07-23T18:14:20.86363+03:00", "2026-07-23T18:14:20+03:00"),
            # "," is the other ISO-8601 fraction separator (3.10 rejects it as well)
            ("2026-06-03T10:43:22,86363+03:00", "2026-06-03T10:43:22+03:00"),
            # truncated, never rounded up — not even across a day boundary
            ("2026-06-03T10:43:20.9+03:00", "2026-06-03T10:43:20+03:00"),
            ("2026-06-03T23:59:59.9+03:00", "2026-06-03T23:59:59+03:00"),
            # a space date/time separator (fromisoformat allows any single one)
            ("2026-06-03 10:43:22.5+03:00", "2026-06-03T10:43:22+03:00"),
            # Z is replaced with +00:00 first, so the fraction is still stripped
            ("2026-06-03T00:30:00.12345Z", "2026-06-03T03:30:00+03:00"),
            # right-hand boundary of the fraction: a negative offset, and none at all
            ("2026-06-03T10:43:22.5-05:00", "2026-06-03T18:43:22+03:00"),
            ("2026-06-03T10:43:22.5", "2026-06-03T10:43:22+03:00"),
        ],
    )
    def test_datetime_fraction_is_dropped(self, tmp_path, raw_date, expected):
        """Any fraction, any precision, any separator → seconds precision.

        Before the fix the symptom was version dependent: 3.10 raised, 3.11+ let
        the fraction through (prod incident, see ADR-0005).
        """
        op = _make_operator(str(tmp_path))
        records = [{"id": 1, "newbuildingId": 10, "billingPrice": 0, "date": raw_date}]
        hook = _make_hook_mock([])
        enriched = op._enrich(records, hook, "msk")
        assert enriched[0]["datetime"] == expected
        assert "." not in enriched[0]["datetime"]

    @pytest.mark.parametrize(
        "raw",
        [
            "23.07.2026",  # nothing normalisation touches
            # normalisation DOES rewrite these before parsing (Z -> +00:00, fraction
            # dropped), so only re-raising with raw_dt keeps the message verbatim
            "2026-07-23T18:14:20.86363+03:00Z",
            "2026-07-23T18:14:20.86363+03:00 ",
            "2026-07-23T18:14:20.86363Z+03:00",
            # two fractions: stripping the first one would leave a well-formed
            # "…20.999+03:00", i.e. repair broken data — the fraction is bounded
            # on the right (offset sign or end of string) so this still fails
            "2026-07-23T18:14:20.12345.999+03:00",
        ],
    )
    def test_unparsable_date_error_quotes_the_raw_value(self, tmp_path, raw):
        """The failure echoes exactly what Cian sent, not the rewritten string.

        Root-causing the prod incident relied on the log showing the verbatim
        value — that is how the 5-digit fraction was spotted (see ADR-0005).
        """
        op = _make_operator(str(tmp_path))
        records = [{"id": 7, "newbuildingId": 10, "billingPrice": 0, "date": raw}]
        hook = _make_hook_mock([])
        with pytest.raises(AirflowException) as excinfo:
            op._enrich(records, hook, "msk")
        assert repr(raw) in str(excinfo.value)
        assert "id=7" in str(excinfo.value)

    @pytest.mark.parametrize(
        "raw_date,expected_on_311",
        [
            # dot after the offset — read as a fractional UTC offset on 3.11+
            ("2026-07-23T18:14:20+03:00.5", "2026-07-23T18:14:19+03:00"),
            ("2026-07-23T18:14:20+03:00:00.5", "2026-07-23T18:14:19+03:00"),
            # ISO basic format (no colons) — only 3.11+ parses it at all
            ("20260723T181420.86363+0300", "2026-07-23T18:14:20+03:00"),
        ],
    )
    def test_datetime_with_offset_fraction_or_basic_format(
        self, tmp_path, raw_date, expected_on_311
    ):
        """Untouched by normalisation: rejected outright on < 3.11, seconds on 3.11+.

        Neither branch may silently repair the value ("…20+03:00.5" must not
        become "…20+03:00") or leak a fraction into the output (see ADR-0005).
        """
        op = _make_operator(str(tmp_path))
        records = [{"id": 1, "newbuildingId": 10, "billingPrice": 0, "date": raw_date}]
        hook = _make_hook_mock([])
        if sys.version_info < (3, 11):
            with pytest.raises(AirflowException, match="unparsable 'date'"):
                op._enrich(records, hook, "msk")
        else:
            enriched = op._enrich(records, hook, "msk")
            assert enriched[0]["datetime"] == expected_on_311
            assert "." not in enriched[0]["datetime"]

    def test_missing_date_field_raises_airflow_exception(self, tmp_path):
        op = _make_operator(str(tmp_path))
        records = [{"id": 7, "newbuildingId": 10, "billingPrice": 0}]  # no "date" key
        hook = _make_hook_mock([])
        with pytest.raises(AirflowException, match="id=7 is missing required field 'date'"):
            op._enrich(records, hook, "msk")

    def test_non_string_date_raises_airflow_exception(self, tmp_path):
        """A non-string `date` (e.g. an epoch number) fails like the missing-field case."""
        op = _make_operator(str(tmp_path))
        records = [{"id": 7, "newbuildingId": 10, "billingPrice": 0, "date": 1769184860}]
        hook = _make_hook_mock([])
        with pytest.raises(AirflowException, match="id=7 has a non-string 'date'"):
            op._enrich(records, hook, "msk")

    def test_empty_date_string_raises_airflow_exception(self, tmp_path):
        """An empty string is malformed data, not a missing field — it fails loudly."""
        op = _make_operator(str(tmp_path))
        records = [{"id": 7, "newbuildingId": 10, "billingPrice": 0, "date": ""}]
        hook = _make_hook_mock([])
        with pytest.raises(AirflowException, match="unparsable 'date'"):
            op._enrich(records, hook, "msk")

    def test_enriched_record_has_exactly_csv_fields(self, tmp_path):
        op = _make_operator(str(tmp_path))
        records = [{"id": 1, "newbuildingId": 10, "billingPrice": 0, "date": "2024-01-15T10:00:00"}]
        hook = _make_hook_mock([])
        enriched = op._enrich(records, hook, "msk")
        assert set(enriched[0].keys()) == set(_CSV_FIELDS)

    def test_enrich_adds_snapshot_ts_when_provided(self, tmp_path):
        op = _make_operator(str(tmp_path))
        records = [{"id": 1, "newbuildingId": 10, "billingPrice": 0, "date": "2024-01-15T10:00:00"}]
        hook = _make_hook_mock([])
        enriched = op._enrich(records, hook, "msk", snapshot_ts="2024-01-15T12:00:00")
        assert enriched[0][_SNAPSHOT_FIELD] == "2024-01-15T12:00:00"

    def test_enrich_skips_snapshot_ts_when_none(self, tmp_path):
        op = _make_operator(str(tmp_path))
        records = [{"id": 1, "newbuildingId": 10, "billingPrice": 0, "date": "2024-01-15T10:00:00"}]
        hook = _make_hook_mock([])
        enriched = op._enrich(records, hook, "msk", snapshot_ts=None)
        assert _SNAPSHOT_FIELD not in enriched[0]

    def test_enrich_adds_account_id_value(self, tmp_path):
        op = _make_operator(str(tmp_path))
        records = [{"id": 1, "newbuildingId": 10, "billingPrice": 0, "date": "2024-01-15T10:00:00"}]
        hook = _make_hook_mock([])
        enriched = op._enrich(records, hook, "acct42")
        assert enriched[0]["account_id"] == "acct42"

    def test_enrich_account_id_key_immediately_after_id(self, tmp_path):
        op = _make_operator(str(tmp_path))
        records = [{"id": 1, "newbuildingId": 10, "billingPrice": 0, "date": "2024-01-15T10:00:00"}]
        hook = _make_hook_mock([])
        enriched = op._enrich(records, hook, "acct42")
        keys = list(enriched[0].keys())
        assert keys[0] == "id"
        assert keys[1] == "account_id"


class TestWrite:
    def test_json_creates_jsonl_file(self, tmp_path):
        op = _make_operator(str(tmp_path), "json")
        path = str(tmp_path / "out.json")
        records = [{"id": 1, "value": "тест"}]
        op._write(records, path)

        with open(path, encoding="utf-8") as f:
            lines = f.readlines()
        assert len(lines) == 1
        assert json.loads(lines[0])["id"] == 1

    def test_csv_creates_file_with_header(self, tmp_path):
        op = _make_operator(str(tmp_path), "csv")
        path = str(tmp_path / "out.csv")
        records = [{f: None for f in _CSV_FIELDS}]
        records[0]["searcher_phone"] = "+79001112233"
        op._write(records, path)

        with open(path, encoding="utf-8") as f:
            reader = csv.DictReader(f)
            rows = list(reader)
        assert len(rows) == 1
        assert "searcher_phone" in rows[0]
        assert "datetime" in rows[0]
        assert "account_id" in rows[0]
        assert len(rows[0]) == 19

    def test_csv_phones_quoted(self, tmp_path):
        op = _make_operator(str(tmp_path), "csv")
        path = str(tmp_path / "out.csv")
        records = [{f: None for f in _CSV_FIELDS}]
        records[0]["searcher_phone"] = "+79001112233"
        op._write(records, path)

        with open(path, encoding="utf-8") as f:
            content = f.read()
        assert '"+79001112233"' in content

    def test_empty_records_json_creates_empty_file(self, tmp_path):
        op = _make_operator(str(tmp_path), "json")
        path = str(tmp_path / "out.json")
        op._write([], path)
        assert os.path.getsize(path) == 0

    def test_empty_records_csv_creates_header_only(self, tmp_path):
        op = _make_operator(str(tmp_path), "csv")
        path = str(tmp_path / "out.csv")
        op._write([], path)
        with open(path, encoding="utf-8") as f:
            content = f.read()
        assert "id" in content
        lines = content.strip().split("\n")
        assert len(lines) == 1


def _make_conn_mock(login=None) -> MagicMock:
    conn = MagicMock(spec=Connection)
    conn.login = login
    return conn


class TestExecute:
    def _run_operator(self, tmp_path, output_format="json", run_id="run-1", records=None):
        if records is None:
            records = _sample_records()
        op = _make_operator(str(tmp_path), output_format)
        hook = _make_hook_mock(records, {10: "ЖК Тест"})
        with patch("airflow_provider_cian.operators.builder_reports.CianHook", return_value=hook), \
             patch("airflow_provider_cian.accounts.BaseHook.get_connection",
                   return_value=_make_conn_mock(login="msk")):
            result = op.execute(_make_context(run_id))
        # execute() now returns {"date", "path"} | None; unwrap so string-based
        # asserts below keep working.
        path = result["path"] if result else result
        return path, hook

    def test_json_run_creates_file(self, tmp_path):
        path, _ = self._run_operator(tmp_path)
        assert os.path.exists(path)
        assert path.endswith(".json")

    def test_csv_run_creates_file(self, tmp_path):
        path, _ = self._run_operator(tmp_path, "csv")
        assert os.path.exists(path)
        assert path.endswith(".csv")

    def test_returns_output_path(self, tmp_path):
        path, _ = self._run_operator(tmp_path)
        assert isinstance(path, str)
        assert "2024-01-15" in path

    def test_returns_dict_contract(self, tmp_path):
        """A day with data returns exactly {"date", "path"} describing a real file.

        Asserts a path *property* (exists + extension), not membership: ``"x" in
        result`` would silently degrade to a dict-key check and pass vacuously.
        """
        op = _make_operator(str(tmp_path))
        hook = _make_hook_mock(_sample_records(), {10: "ЖК Тест"})
        with patch("airflow_provider_cian.operators.builder_reports.CianHook", return_value=hook), \
             patch("airflow_provider_cian.accounts.BaseHook.get_connection",
                   return_value=_make_conn_mock(login="msk")):
            result = op.execute(_make_context("run-1"))
        assert isinstance(result, dict)
        assert set(result.keys()) == {"date", "path"}
        assert result["date"] == op.date
        assert os.path.exists(result["path"])
        assert result["path"].endswith(".json")

    @pytest.mark.parametrize("dag_id", _UNUSABLE_DAG_IDS)
    def test_unusable_dag_id_raises_before_hook_is_created(self, tmp_path, dag_id):
        op = _make_operator(str(tmp_path), dag=_make_dag(dag_id), account_id="msk")
        with patch(
            "airflow_provider_cian.operators.builder_reports.CianHook"
        ) as hook_cls:
            with pytest.raises(AirflowException, match="dag_id"):
                op.execute(_make_context())
        hook_cls.assert_not_called()

    def test_same_run_in_different_dags_does_not_share_files(self, tmp_path):
        hook = _make_hook_mock(_sample_records())
        paths = []
        with patch(
            "airflow_provider_cian.operators.builder_reports.CianHook",
            return_value=hook,
        ):
            for dag_id in ("dag_a", "dag_b"):
                op = _make_operator(
                    str(tmp_path), dag=_make_dag(dag_id), account_id="msk"
                )
                paths.append(op.execute(_make_context("run-1"))["path"])

        assert os.path.dirname(paths[0]) != os.path.dirname(paths[1])
        assert all(os.path.exists(p) for p in paths)

    def test_idempotent_retry_deletes_old_file(self, tmp_path):
        op = _make_operator(str(tmp_path))
        ctx = _make_context("run-retry")
        hook = _make_hook_mock(_sample_records(), {10: "ЖК Тест"})

        with patch("airflow_provider_cian.operators.builder_reports.CianHook", return_value=hook), \
             patch("airflow_provider_cian.accounts.BaseHook.get_connection",
                   return_value=_make_conn_mock(login="msk")):
            path1 = op.execute(ctx)["path"]

        with open(path1, "w") as f:
            f.write("old content")

        with patch("airflow_provider_cian.operators.builder_reports.CianHook", return_value=hook), \
             patch("airflow_provider_cian.accounts.BaseHook.get_connection",
                   return_value=_make_conn_mock(login="msk")):
            path2 = op.execute(ctx)["path"]

        assert path1 == path2
        content = open(path2).read()
        assert "old content" not in content

    def test_different_run_ids_separate_dirs(self, tmp_path):
        path1, _ = self._run_operator(tmp_path, run_id="run-aaa")
        path2, _ = self._run_operator(tmp_path, run_id="run-bbb")
        assert os.path.dirname(path1) != os.path.dirname(path2)

    def test_json_enriched_content(self, tmp_path):
        path, _ = self._run_operator(tmp_path)
        with open(path, encoding="utf-8") as f:
            records = [json.loads(line) for line in f if line.strip()]
        assert len(records) == 2
        first = records[0]
        assert first["datetime"] == "2024-01-15T10:43:22+03:00"
        assert first["date"] == "2024-01-15"
        assert first["newbuilding_name"] == "ЖК Тест"
        assert first["is_targeted"] is True

    def test_json_output_file_has_no_sub_second_fraction(self, tmp_path):
        """The truncation survives to the written file, not just to _enrich's return value."""
        records = _sample_records()
        records[0]["date"] = "2024-01-15T10:43:22.86363+03:00"
        path, _ = self._run_operator(tmp_path, records=records)
        with open(path, encoding="utf-8") as f:
            written = [json.loads(line) for line in f if line.strip()]
        assert written[0]["datetime"] == "2024-01-15T10:43:22+03:00"
        assert "." not in written[0]["datetime"]

    def test_csv_output_file_has_no_sub_second_fraction(self, tmp_path):
        """The truncation survives to the written file, not just to _enrich's return value."""
        records = _sample_records()
        records[0]["date"] = "2024-01-15T10:43:22.86363+03:00"
        path, _ = self._run_operator(tmp_path, output_format="csv", records=records)
        with open(path, encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        assert rows[0]["datetime"] == "2024-01-15T10:43:22+03:00"
        assert "." not in rows[0]["datetime"]

    def test_custom_base_dir(self, tmp_path):
        custom_dir = str(tmp_path / "custom")
        op = CianBuilderReportsOperator(
            task_id="t",
            cian_conn_id="cian_test",
            date="2024-01-15",
            base_dir=custom_dir,
            output_format="json",
        )
        hook = _make_hook_mock(_sample_records(), {10: "ЖК Тест"})
        with patch("airflow_provider_cian.operators.builder_reports.CianHook", return_value=hook), \
             patch("airflow_provider_cian.accounts.BaseHook.get_connection",
                   return_value=_make_conn_mock(login="msk")):
            path = op.execute(_make_context("run-1"))["path"]
        assert path.startswith(custom_dir)


class TestSnapshotTs:
    """Tests for the add_snapshot_ts parameter."""

    def _run_with_snapshot(self, tmp_path, output_format="json", records=None):
        if records is None:
            records = _sample_records()
        op = _make_operator(str(tmp_path), output_format=output_format, add_snapshot_ts=True)
        hook = _make_hook_mock(records, {10: "ЖК Тест"})
        with patch("airflow_provider_cian.operators.builder_reports.CianHook", return_value=hook), \
             patch("airflow_provider_cian.accounts.BaseHook.get_connection",
                   return_value=_make_conn_mock(login="msk")):
            result = op.execute(_make_context("run-snap"))
        # execute() now returns {"date", "path"} | None; unwrap the path.
        return result["path"] if result else result

    def test_snapshot_ts_json_records(self, tmp_path):
        """snapshot_ts is present in every record, has the correct value, and key set is exactly 20."""
        path = self._run_with_snapshot(tmp_path)
        with open(path, encoding="utf-8") as f:
            records = [json.loads(line) for line in f if line.strip()]
        assert len(records) == 2
        # _make_context sets start_date = datetime(2024, 1, 15, 12, 0, 0)
        expected_ts = "2024-01-15T12:00:00"
        for record in records:
            assert _SNAPSHOT_FIELD in record
            assert record[_SNAPSHOT_FIELD] == expected_ts
            assert set(record.keys()) == set(_CSV_FIELDS) | {_SNAPSHOT_FIELD}

    def test_snapshot_ts_absent_by_default(self, tmp_path):
        op = _make_operator(str(tmp_path))  # add_snapshot_ts=False by default
        hook = _make_hook_mock(_sample_records(), {10: "ЖК Тест"})
        with patch("airflow_provider_cian.operators.builder_reports.CianHook", return_value=hook), \
             patch("airflow_provider_cian.accounts.BaseHook.get_connection",
                   return_value=_make_conn_mock(login="msk")):
            path = op.execute(_make_context("run-nosnap"))["path"]
        with open(path, encoding="utf-8") as f:
            records = [json.loads(line) for line in f if line.strip()]
        assert _SNAPSHOT_FIELD not in records[0]
        assert set(records[0].keys()) == set(_CSV_FIELDS)

    def test_snapshot_ts_not_in_csv_even_when_flag_on(self, tmp_path):
        path = self._run_with_snapshot(tmp_path, output_format="csv")
        with open(path, encoding="utf-8") as f:
            reader = csv.DictReader(f)
            fieldnames = reader.fieldnames
            rows = list(reader)
        assert fieldnames == _CSV_FIELDS
        assert len(rows[0]) == 19

    def test_empty_records_with_snapshot_ts_returns_none_and_no_file(self, tmp_path):
        op = _make_operator(str(tmp_path), add_snapshot_ts=True)
        hook = _make_hook_mock([], {})
        with patch("airflow_provider_cian.operators.builder_reports.CianHook", return_value=hook), \
             patch("airflow_provider_cian.accounts.BaseHook.get_connection",
                   return_value=_make_conn_mock(login="msk")):
            result = op.execute(_make_context("run-snap"))
        assert result is None
        expected_path = op._build_path("run-snap", "msk")
        assert not os.path.exists(expected_path)


class TestValidation:
    def test_invalid_format_raises_value_error(self):
        with pytest.raises(ValueError, match="output_format"):
            CianBuilderReportsOperator(
                task_id="t",
                cian_conn_id="cian_test",
                date="2024-01-15",
                output_format="parquet",
            )


class TestDateValidation:
    """execute() rejects any `date` that is not a zero-padded, calendar-valid ISO date.

    `date` is a template field that lands verbatim in the output filename and BQ/S3
    partition paths; it is the only unsanitized path component, so a bad value must
    fail fast — before a hook is built and before the connection is read.
    """

    @pytest.mark.parametrize(
        "bad_date",
        [
            "../../evil",
            "2024/01/15",
            "2024-1-5",
            "not-a-date",
            "",
            "2026-13-45",
            "2024-02-30",
            "２０２６-０７-２１",  # full-width (Unicode) digits
            None,
        ],
    )
    def test_execute_with_invalid_date_raises(self, tmp_path, bad_date):
        op = CianBuilderReportsOperator(
            task_id="test_collect",
            cian_conn_id="cian_test",
            date=bad_date,
            base_dir=str(tmp_path),
            output_format="json",
        )

        with patch("airflow_provider_cian.operators.builder_reports.CianHook") as MockHook, \
             patch("airflow_provider_cian.accounts.BaseHook.get_connection") as mock_get_conn:
            with pytest.raises(AirflowException, match="date must be") as exc_info:
                op.execute(_make_context("run-1"))

        # The offending value/type is echoed back in the message.
        assert repr(bad_date) in str(exc_info.value)

        # Validation runs BEFORE any hook is built AND before the connection is
        # read (resolve_cabinet_id only reads the connection in single-account
        # mode, i.e. account_id=None — which is the mode under test here).
        MockHook.assert_not_called()
        mock_get_conn.assert_not_called()

    def test_execute_with_valid_date_passes(self, tmp_path):
        """A well-formed date runs through as before (regression guard)."""
        op = _make_operator(str(tmp_path))  # date="2024-01-15"
        hook = _make_hook_mock(_sample_records(), {10: "ЖК Тест"})
        with patch("airflow_provider_cian.operators.builder_reports.CianHook", return_value=hook), \
             patch("airflow_provider_cian.accounts.BaseHook.get_connection",
                   return_value=_make_conn_mock(login="msk")):
            result = op.execute(_make_context("run-1"))
        assert result["date"] == "2024-01-15"
        assert os.path.exists(result["path"])


class TestBuildPathWithCabinetId:
    def test_with_cabinet_id_includes_cabinet_in_path(self, tmp_path):
        op = _make_operator(str(tmp_path))
        path = op._build_path("run-1", "abc")
        assert "abc" in path
        assert path.endswith(".json")

    def test_build_path_no_sanitization_trusted_cabinet_id(self, tmp_path):
        """_build_path trusts cabinet_id — it does NOT sanitize it (that is the
        caller's job via resolve_cabinet_id). A value with a special char that the
        sanitizer WOULD alter must survive verbatim as its own path segment."""
        op = _make_operator(str(tmp_path))
        path = op._build_path("run-1", "a.b")
        parts = path.split(os.sep)
        # The trusted value survives as-is; it was NOT rewritten to "a_b".
        assert "a.b" in parts
        assert "a_b" not in parts


class TestExecuteWithAccount:
    def _run_with_account_id(self, tmp_path, account_id, records=None):
        if records is None:
            records = _sample_records()
        op = CianBuilderReportsOperator(
            task_id="test_collect",
            cian_conn_id="cian_test",
            date="2024-01-15",
            base_dir=str(tmp_path),
            output_format="json",
            account_id=account_id,
        )
        hook = _make_hook_mock(records, {10: "ЖК Тест"})

        with patch("airflow_provider_cian.operators.builder_reports.CianHook") as MockHook:
            MockHook.return_value = hook
            result = op.execute(_make_context("run-1"))

        # execute() now returns {"date", "path"} | None; unwrap the path.
        path = result["path"] if result else result
        return path, MockHook

    def test_execute_with_account_path_contains_cabinet_id(self, tmp_path):
        path, _ = self._run_with_account_id(tmp_path, Account(id="abc").id)
        assert "abc" in path

    def test_execute_with_account_sanitized_id_in_path(self, tmp_path):
        """Account(id='a.b') sanitizes to 'a_b' via __post_init__, path uses sanitized id."""
        path, _ = self._run_with_account_id(tmp_path, Account(id="a.b").id)
        assert "a_b" in path

    def test_execute_with_account_hook_created_with_account_id(self, tmp_path):
        _, MockHook = self._run_with_account_id(tmp_path, "abc")
        MockHook.assert_called_once_with(cian_conn_id="cian_test", account_id="abc")

    def test_execute_with_account_hook_kwargs_only_conn_and_account(self, tmp_path):
        """Operator passes only cian_conn_id and account_id to CianHook — nothing else."""
        _, MockHook = self._run_with_account_id(tmp_path, "abc")
        call_kwargs = MockHook.call_args.kwargs
        assert set(call_kwargs.keys()) == {"cian_conn_id", "account_id"}

    def test_execute_without_account_with_conn_login_path_has_login(self, tmp_path):
        op = CianBuilderReportsOperator(
            task_id="test_collect",
            cian_conn_id="cian_test",
            date="2024-01-15",
            base_dir=str(tmp_path),
            output_format="json",
        )
        hook = _make_hook_mock(_sample_records(), {10: "ЖК Тест"})
        mock_conn = _make_conn_mock(login="msk")

        with patch("airflow_provider_cian.operators.builder_reports.CianHook", return_value=hook), \
             patch("airflow_provider_cian.accounts.BaseHook.get_connection",
                   return_value=mock_conn):
            path = op.execute(_make_context("run-1"))["path"]

        assert "msk" in path

    def test_execute_without_account_without_conn_login_raises(self, tmp_path):
        """Single-account mode without conn.login: fail fast, before any hook/API call."""
        op = CianBuilderReportsOperator(
            task_id="test_collect",
            cian_conn_id="cian_test",
            date="2024-01-15",
            base_dir=str(tmp_path),
            output_format="json",
        )
        mock_conn = _make_conn_mock(login=None)

        with patch("airflow_provider_cian.operators.builder_reports.CianHook") as MockHook, \
             patch("airflow_provider_cian.accounts.BaseHook.get_connection",
                   return_value=mock_conn):
            with pytest.raises(AirflowException, match="Account ID is required") as exc_info:
                op.execute(_make_context("run-1"))

        # The message interpolates the connection id and points at the fix.
        msg = str(exc_info.value)
        assert "cian_test" in msg
        assert "account_id" in msg

        # No hook is created and no HTTP request is made before the validation fires.
        MockHook.assert_not_called()

    def test_execute_with_empty_account_id_raises(self, tmp_path):
        """account_id="" fails with the same early AirflowException before CianHook is built."""
        op = CianBuilderReportsOperator(
            task_id="test_collect",
            cian_conn_id="cian_test",
            date="2024-01-15",
            base_dir=str(tmp_path),
            output_format="json",
            account_id="",
        )

        with patch("airflow_provider_cian.operators.builder_reports.CianHook") as MockHook:
            with pytest.raises(AirflowException, match="Account ID is required") as exc_info:
                op.execute(_make_context("run-1"))

        msg = str(exc_info.value)
        assert "cian_test" in msg
        assert "account_id" in msg

        MockHook.assert_not_called()

    def test_execute_multi_mode_does_not_read_connection(self, tmp_path):
        """In multi-mode (account_id set), resolve_cabinet_id must not call get_connection."""
        op = CianBuilderReportsOperator(
            task_id="test_collect",
            cian_conn_id="cian_test",
            date="2024-01-15",
            base_dir=str(tmp_path),
            output_format="json",
            account_id="some_account",
        )
        hook = _make_hook_mock(_sample_records(), {10: "ЖК Тест"})

        with patch("airflow_provider_cian.operators.builder_reports.CianHook", return_value=hook), \
             patch("airflow_provider_cian.accounts.BaseHook.get_connection") as mock_get_conn:
            op.execute(_make_context("run-1"))

        mock_get_conn.assert_not_called()

    def test_account_id_takes_priority_over_conn_login(self, tmp_path):
        """When account_id is set, it is used as cabinet_id even if conn.login is present."""
        op = CianBuilderReportsOperator(
            task_id="test_collect",
            cian_conn_id="cian_test",
            date="2024-01-15",
            base_dir=str(tmp_path),
            output_format="json",
            account_id="acct123",
        )
        hook = _make_hook_mock(_sample_records(), {10: "ЖК Тест"})
        mock_conn = _make_conn_mock(login="some_login")

        with patch("airflow_provider_cian.operators.builder_reports.CianHook") as MockHook:
            MockHook.return_value = hook
            path = op.execute(_make_context("run-1"))["path"]

        # Path uses account_id, not conn.login
        assert "acct123" in path
        assert "some_login" not in path
        # Hook is created with account_id
        MockHook.assert_called_once_with(cian_conn_id="cian_test", account_id="acct123")


class TestExecuteEmptyDay:
    """execute() on an empty day: no file, no run directory, returns None."""

    def _run_empty(self, tmp_path, output_format="json", run_id="run-empty"):
        op = _make_operator(str(tmp_path), output_format)
        hook = _make_hook_mock([], {})
        with patch("airflow_provider_cian.operators.builder_reports.CianHook", return_value=hook), \
             patch("airflow_provider_cian.accounts.BaseHook.get_connection",
                   return_value=_make_conn_mock(login="msk")):
            result = op.execute(_make_context(run_id))
        return result, op

    def test_empty_day_json_returns_none_no_file(self, tmp_path):
        result, op = self._run_empty(tmp_path, "json")
        assert result is None
        assert not os.path.exists(op._build_path("run-empty", "msk"))

    def test_empty_day_csv_returns_none_no_file(self, tmp_path):
        result, op = self._run_empty(tmp_path, "csv")
        assert result is None
        assert not os.path.exists(op._build_path("run-empty", "msk"))

    def test_empty_day_creates_no_run_directory(self, tmp_path):
        result, op = self._run_empty(tmp_path)
        assert result is None
        run_dir = os.path.dirname(op._build_path("run-empty", "msk"))
        assert not os.path.exists(run_dir)

    def test_empty_day_creates_no_run_directory_but_keeps_sibling(self, tmp_path):
        """A run directory created by a neighbouring non-empty date is left intact."""
        op = _make_operator(str(tmp_path))
        run_id = "run-shared"
        run_dir = os.path.dirname(op._build_path(run_id, "msk"))
        os.makedirs(run_dir, exist_ok=True)  # a sibling date created this earlier
        hook = _make_hook_mock([], {})
        with patch("airflow_provider_cian.operators.builder_reports.CianHook", return_value=hook), \
             patch("airflow_provider_cian.accounts.BaseHook.get_connection",
                   return_value=_make_conn_mock(login="msk")):
            result = op.execute(_make_context(run_id))
        assert result is None
        assert os.path.exists(run_dir)  # not removed
        assert not os.path.exists(op._build_path(run_id, "msk"))  # but no file for this date

    def test_stale_file_removed_even_when_no_data(self, tmp_path):
        """A file left by a previous attempt is deleted even if this run has no data."""
        op = _make_operator(str(tmp_path))
        run_id = "run-retry-empty"
        stale_path = op._build_path(run_id, "msk")
        os.makedirs(os.path.dirname(stale_path), exist_ok=True)
        with open(stale_path, "w") as f:
            f.write("stale content")
        hook = _make_hook_mock([], {})
        with patch("airflow_provider_cian.operators.builder_reports.CianHook", return_value=hook), \
             patch("airflow_provider_cian.accounts.BaseHook.get_connection",
                   return_value=_make_conn_mock(login="msk")):
            result = op.execute(_make_context(run_id))
        assert result is None
        assert not os.path.exists(stale_path)


class TestAccountIdInOutput:
    """account_id ends up in the actual JSON/CSV rows with the sanitized value."""

    def _run_single_account(self, tmp_path, login, output_format="json", records=None):
        if records is None:
            records = _sample_records()
        op = _make_operator(str(tmp_path), output_format)
        hook = _make_hook_mock(records, {10: "ЖК Тест"})
        with patch("airflow_provider_cian.operators.builder_reports.CianHook", return_value=hook), \
             patch("airflow_provider_cian.accounts.BaseHook.get_connection",
                   return_value=_make_conn_mock(login=login)):
            result = op.execute(_make_context("run-1"))
        return result["path"], op

    def _run_multi_account(self, tmp_path, account_id, output_format="json", records=None):
        if records is None:
            records = _sample_records()
        op = CianBuilderReportsOperator(
            task_id="test_collect",
            cian_conn_id="cian_test",
            date="2024-01-15",
            base_dir=str(tmp_path),
            output_format=output_format,
            account_id=account_id,
        )
        hook = _make_hook_mock(records, {10: "ЖК Тест"})
        with patch("airflow_provider_cian.operators.builder_reports.CianHook", return_value=hook):
            result = op.execute(_make_context("run-1"))
        return result["path"], op

    def _read_json(self, path):
        with open(path, encoding="utf-8") as f:
            return [json.loads(line) for line in f if line.strip()]

    def _read_csv(self, path):
        with open(path, encoding="utf-8") as f:
            return list(csv.DictReader(f))

    def test_json_rows_have_account_id_right_after_id(self, tmp_path):
        path, _ = self._run_single_account(tmp_path, login="msk")
        records = self._read_json(path)
        assert len(records) == 2
        for record in records:
            keys = list(record.keys())
            assert keys[0] == "id"
            assert keys[1] == "account_id"
            assert record["account_id"] == "msk"

    def test_csv_header_account_id_is_second_column(self, tmp_path):
        path, _ = self._run_single_account(tmp_path, login="msk", output_format="csv")
        with open(path, encoding="utf-8") as f:
            fieldnames = csv.DictReader(f).fieldnames
        assert fieldnames[0] == "id"
        assert fieldnames[1] == "account_id"

    def test_csv_rows_have_account_id_value_single_account(self, tmp_path):
        path, _ = self._run_single_account(tmp_path, login="msk", output_format="csv")
        rows = self._read_csv(path)
        assert len(rows) == 2
        for row in rows:
            assert row["account_id"] == "msk"

    def test_single_account_login_is_sanitized_in_rows(self, tmp_path):
        # raw login "a.b" -> sanitized "a_b" in both rows and path
        path, _ = self._run_single_account(tmp_path, login="a.b")
        assert "a_b" in path
        records = self._read_json(path)
        for record in records:
            assert record["account_id"] == "a_b"

    def test_csv_rows_have_account_id_value_multi_account(self, tmp_path):
        path, _ = self._run_multi_account(tmp_path, account_id="acct42", output_format="csv")
        rows = self._read_csv(path)
        assert len(rows) == 2
        for row in rows:
            assert row["account_id"] == "acct42"

    def test_multi_account_uses_account_id_not_login(self, tmp_path):
        # Even if a conn.login existed, multi-account mode never reads it — rows carry account_id.
        path, _ = self._run_multi_account(tmp_path, account_id="acct42")
        records = self._read_json(path)
        for record in records:
            assert record["account_id"] == "acct42"

    def test_multi_account_raw_id_sanitized_in_rows_and_path(self, tmp_path):
        # raw account_id "a.b" -> sanitized "a_b" identically in path and data
        path, _ = self._run_multi_account(tmp_path, account_id="a.b")
        assert "a_b" in path
        records = self._read_json(path)
        for record in records:
            assert record["account_id"] == "a_b"

    def test_multi_account_raw_id_sanitized_in_csv_cells(self, tmp_path):
        # A raw/special-char account_id lands sanitized in the CSV cells too,
        # read back via csv.DictReader (not just the path).
        path, _ = self._run_multi_account(tmp_path, account_id="a.b", output_format="csv")
        assert "a_b" in path
        rows = self._read_csv(path)
        assert len(rows) == 2
        for row in rows:
            assert row["account_id"] == "a_b"
