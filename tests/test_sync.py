"""Unit tests for dbt-superset-sync."""

import json
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

import dbt_superset_sync as sync
from dbt_superset_sync import _is_metricflow, _build_semantic_index, _parse_model_ref


# ─── _slugify ────────────────────────────────────────────────────────────────

def test_slugify_basic():
    assert sync._slugify("Dashboard Acme", "fallback") == "dashboard_acme"

def test_slugify_special_chars():
    assert sync._slugify("Sales (Q4/2024)", "fallback") == "sales_q42024"

def test_slugify_hyphens():
    assert sync._slugify("dashboard-testa", "fallback") == "dashboard_testa"

def test_slugify_empty_uses_fallback():
    assert sync._slugify("---", "dashboard_99") == "dashboard_99"


# ─── get_exposed_models ───────────────────────────────────────────────────────

def _make_node(name, description="desc", hidden=False, schema="gold", tags=None):
    return {
        "resource_type": "model",
        "name": name,
        "description": description,
        "unique_id": f"model.project.{name}",
        "schema": schema,
        "tags": tags or [],
        "config": {"meta": {"hidden": hidden}, "tags": tags or []},
        "columns": {},
    }

def test_get_exposed_models_excludes_hidden():
    manifest = {"nodes": {
        "model.p.a": _make_node("a", hidden=False),
        "model.p.b": _make_node("b", hidden=True),
    }}
    result = sync.get_exposed_models(manifest)
    assert "a" in result
    assert "b" not in result

def test_get_exposed_models_excludes_no_description():
    manifest = {"nodes": {
        "model.p.a": _make_node("a", description=""),
        "model.p.b": _make_node("b", description="A real description"),
    }}
    result = sync.get_exposed_models(manifest)
    assert "a" not in result
    assert "b" in result

def test_get_exposed_models_ignores_non_models():
    manifest = {"nodes": {
        "test.p.a": {**_make_node("a"), "resource_type": "test"},
    }}
    assert sync.get_exposed_models(manifest) == {}


# ─── filter_models_by_tags ───────────────────────────────────────────────────

def test_filter_by_tags_matches():
    models = {
        "a": _make_node("a", tags=["marketing", "gold"]),
        "b": _make_node("b", tags=["finance"]),
        "c": _make_node("c", tags=[]),
    }
    result = sync.filter_models_by_tags(models, "marketing")
    assert set(result.keys()) == {"a"}

def test_filter_by_tags_case_insensitive():
    models = {"a": _make_node("a", tags=["Marketing"])}
    result = sync.filter_models_by_tags(models, "marketing")
    assert "a" in result

def test_filter_by_tags_multiple():
    models = {
        "a": _make_node("a", tags=["marketing"]),
        "b": _make_node("b", tags=["finance"]),
    }
    result = sync.filter_models_by_tags(models, "marketing,finance")
    assert set(result.keys()) == {"a", "b"}


# ─── get_dbt_metrics ─────────────────────────────────────────────────────────

def _make_metric(name, model_uid, method, expression, label=None):
    return {
        "name": name,
        "label": label or name,
        "description": f"Metric {name}",
        "calculation_method": method,
        "expression": expression,
        "model_unique_id": model_uid,
    }

def test_get_dbt_metrics_sum():
    manifest = {"metrics": {
        "metric.p.total_likes": _make_metric(
            "total_likes", "model.p.fct", "sum", "likes", label="Total Likes"
        )
    }}
    result = sync.get_dbt_metrics(manifest, "model.p.fct")
    assert len(result) == 1
    assert result[0]["expression"] == "SUM(likes)"
    assert result[0]["metric_type"] == "sum"
    assert result[0]["verbose_name"] == "Total Likes"

def test_get_dbt_metrics_count_distinct():
    manifest = {"metrics": {
        "metric.p.unique_accounts": _make_metric(
            "unique_accounts", "model.p.fct", "count_distinct", "account_id"
        )
    }}
    result = sync.get_dbt_metrics(manifest, "model.p.fct")
    assert result[0]["expression"] == "COUNT(DISTINCT account_id)"

def test_get_dbt_metrics_derived_passthrough():
    manifest = {"metrics": {
        "metric.p.ratio": _make_metric(
            "ratio", "model.p.fct", "derived", "SUM(a) / SUM(b)"
        )
    }}
    result = sync.get_dbt_metrics(manifest, "model.p.fct")
    assert result[0]["expression"] == "SUM(a) / SUM(b)"

def test_get_dbt_metrics_wrong_model():
    manifest = {"metrics": {
        "metric.p.total_likes": _make_metric("total_likes", "model.p.other", "sum", "likes")
    }}
    assert sync.get_dbt_metrics(manifest, "model.p.fct") == []

def test_get_dbt_metrics_empty_manifest():
    assert sync.get_dbt_metrics({}, "model.p.fct") == []


# ─── _merge_columns ──────────────────────────────────────────────────────────

def _superset_col(name, description="", verbose_name=""):
    return {
        "column_name": name, "description": description,
        "verbose_name": verbose_name, "type": "VARCHAR",
        "filterable": True, "groupby": True, "is_active": True,
        "is_dttm": False, "python_date_format": None,
        "expression": None, "extra": None,
    }

def _dbt_col(description="", verbose_name=None):
    col = {"description": description, "meta": {}}
    if verbose_name:
        col["meta"]["verbose_name"] = verbose_name
    return col

def test_merge_columns_sets_description():
    existing = [_superset_col("likes")]
    dbt_cols = {"likes": _dbt_col(description="Number of likes")}
    result = sync._merge_columns(existing, dbt_cols, no_overwrite=False)
    assert result[0]["description"] == "Number of likes"

def test_merge_columns_sets_verbose_name():
    existing = [_superset_col("followers_count")]
    dbt_cols = {"followers_count": _dbt_col(verbose_name="Followers")}
    result = sync._merge_columns(existing, dbt_cols, no_overwrite=False)
    assert result[0]["verbose_name"] == "Followers"

def test_merge_columns_no_overwrite_respects_existing():
    existing = [_superset_col("likes", description="Manual description")]
    dbt_cols = {"likes": _dbt_col(description="dbt description")}
    result = sync._merge_columns(existing, dbt_cols, no_overwrite=True)
    assert result[0]["description"] == "Manual description"

def test_merge_columns_no_overwrite_fills_empty():
    existing = [_superset_col("likes", description="")]
    dbt_cols = {"likes": _dbt_col(description="dbt description")}
    result = sync._merge_columns(existing, dbt_cols, no_overwrite=True)
    assert result[0]["description"] == "dbt description"

def test_merge_columns_case_insensitive():
    existing = [_superset_col("AccountID")]
    dbt_cols = {"accountid": _dbt_col(description="The account ID")}
    result = sync._merge_columns(existing, dbt_cols, no_overwrite=False)
    assert result[0]["description"] == "The account ID"

def test_merge_columns_strips_type_generic():
    col = {**_superset_col("likes"), "type_generic": 0}
    result = sync._merge_columns([col], {}, no_overwrite=False)
    assert "type_generic" not in result[0]


# ─── _merge_metrics ──────────────────────────────────────────────────────────

def _sup_metric(name, description="", verbose_name=""):
    return {
        "id": 1, "metric_name": name, "description": description,
        "verbose_name": verbose_name, "expression": f"SUM({name})",
        "metric_type": "sum", "extra": None, "d3format": None, "warning_text": None,
    }

def test_merge_metrics_adds_new():
    existing = []
    dbt = [{"metric_name": "total_likes", "verbose_name": "Total Likes",
            "description": "desc", "expression": "SUM(likes)", "metric_type": "sum"}]
    result = sync._merge_metrics(existing, dbt, no_overwrite=False)
    assert len(result) == 1
    assert result[0]["metric_name"] == "total_likes"

def test_merge_metrics_updates_existing():
    existing = [_sup_metric("total_likes", description="old")]
    dbt = [{"metric_name": "total_likes", "verbose_name": "Total Likes",
            "description": "new desc", "expression": "SUM(likes)", "metric_type": "sum"}]
    result = sync._merge_metrics(existing, dbt, no_overwrite=False)
    assert result[0]["description"] == "new desc"

def test_merge_metrics_no_overwrite():
    existing = [_sup_metric("total_likes", description="manual")]
    dbt = [{"metric_name": "total_likes", "verbose_name": "Total Likes",
            "description": "dbt desc", "expression": "SUM(likes)", "metric_type": "sum"}]
    result = sync._merge_metrics(existing, dbt, no_overwrite=True)
    assert result[0]["description"] == "manual"

def test_merge_metrics_keeps_unmatched_existing():
    existing = [_sup_metric("custom_metric")]
    dbt = [{"metric_name": "total_likes", "verbose_name": "TL",
            "description": "", "expression": "SUM(likes)", "metric_type": "sum"}]
    result = sync._merge_metrics(existing, dbt, no_overwrite=False)
    names = {m["metric_name"] for m in result}
    assert names == {"custom_metric", "total_likes"}


# ─── MetricFlow (dbt 1.6+) ───────────────────────────────────────────────────

def _make_metricflow_manifest(model_name="fct_account_daily"):
    return {
        "semantic_models": {
            f"semantic_model.project.{model_name}": {
                "name": model_name,
                "model": f"ref('{model_name}')",
                "measures": [
                    {"name": "total_likes",  "agg": "sum",   "expr": "likes",      "label": "Total Likes",    "description": "Total number of likes"},
                    {"name": "unique_accts", "agg": "count_distinct", "expr": "account_id", "label": "Unique accounts"},
                    {"name": "avg_views",    "agg": "average", "expr": "views",     "label": "Average views"},
                ],
            }
        },
        "metrics": {
            "metric.project.total_likes": {
                "name": "total_likes",
                "label": "Total Likes",
                "description": "Total number of likes",
                "type": "simple",
                "type_params": {"measure": {"name": "total_likes"}},
            },
            "metric.project.unique_accts": {
                "name": "unique_accts",
                "label": "Unique accounts",
                "description": "",
                "type": "simple",
                "type_params": {"measure": {"name": "unique_accts"}},
            },
            "metric.project.like_ratio": {
                "name": "like_ratio",
                "label": "Likes/views ratio",
                "description": "",
                "type": "ratio",
                "type_params": {
                    "numerator": {"name": "total_likes"},
                    "denominator": {"name": "avg_views"},
                },
            },
        },
    }

def test_is_metricflow_true():
    manifest = _make_metricflow_manifest()
    assert _is_metricflow(manifest) is True

def test_is_metricflow_false_old_format():
    manifest = {"metrics": {"m.p.x": {"calculation_method": "sum", "expression": "likes"}}}
    assert _is_metricflow(manifest) is False

def test_is_metricflow_false_empty():
    assert _is_metricflow({}) is False

def test_parse_model_ref():
    assert _parse_model_ref("ref('fct_account_daily')") == "fct_account_daily"
    assert _parse_model_ref('ref("dim_post")') == "dim_post"
    assert _parse_model_ref("") == ""

def test_metricflow_simple_sum():
    manifest = _make_metricflow_manifest()
    index = _build_semantic_index(manifest)
    metrics = index.get("fct_account_daily", [])
    names = {m["metric_name"]: m for m in metrics}
    assert "total_likes" in names
    assert names["total_likes"]["expression"] == "SUM(likes)"
    assert names["total_likes"]["verbose_name"] == "Total Likes"

def test_metricflow_count_distinct():
    manifest = _make_metricflow_manifest()
    index = _build_semantic_index(manifest)
    metrics = index["fct_account_daily"]
    names = {m["metric_name"]: m for m in metrics}
    assert names["unique_accts"]["expression"] == "COUNT_DISTINCT(account_id)"

def test_metricflow_ratio():
    manifest = _make_metricflow_manifest()
    index = _build_semantic_index(manifest)
    metrics = index["fct_account_daily"]
    names = {m["metric_name"]: m for m in metrics}
    assert "like_ratio" in names
    expr = names["like_ratio"]["expression"]
    assert "SUM(likes)" in expr
    assert "NULLIF" in expr

def test_metricflow_wrong_model():
    manifest = _make_metricflow_manifest("fct_account_daily")
    index = _build_semantic_index(manifest)
    assert "dim_post" not in index


# ─── Column order ────────────────────────────────────────────────────────────

def test_merge_columns_respects_dbt_order():
    existing = [
        _superset_col("c"), _superset_col("a"), _superset_col("b"),
    ]
    dbt_cols = {
        "a": _dbt_col("desc a"),
        "b": _dbt_col("desc b"),
        "c": _dbt_col("desc c"),
    }
    result = sync._merge_columns(existing, dbt_cols, no_overwrite=False,
                                 dbt_column_order=["a", "b", "c"])
    assert [r["column_name"] for r in result] == ["a", "b", "c"]

def test_merge_columns_unknown_cols_go_last():
    existing = [
        _superset_col("extra"), _superset_col("a"), _superset_col("b"),
    ]
    dbt_cols = {"a": _dbt_col(), "b": _dbt_col()}
    result = sync._merge_columns(existing, dbt_cols, no_overwrite=False,
                                 dbt_column_order=["a", "b"])
    assert result[-1]["column_name"] == "extra"

def test_merge_columns_no_order_preserves_superset_order():
    existing = [_superset_col("z"), _superset_col("a")]
    result = sync._merge_columns(existing, {}, no_overwrite=False, dbt_column_order=None)
    assert [r["column_name"] for r in result] == ["z", "a"]
