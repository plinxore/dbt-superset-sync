"""
dbt ↔ Superset sync — compatible Superset 6.x

Usage:
  dbt-superset-sync init
  dbt-superset-sync push [--dry-run] [--create-missing] [--no-overwrite]
                         [--certify] [--schemas S] [--models M] [--tags T]
                         [--continue-on-error]
  dbt-superset-sync pull [--list] [--dashboards D] [--output path]

Environment variables:
  SUPERSET_URL               e.g. http://localhost:8088
  SUPERSET_USERNAME          Superset admin username
  SUPERSET_PASSWORD          Superset admin password
  SUPERSET_DATABASE_ID       Database ID for dataset creation (auto-detected)
  SUPERSET_SYNC_SCHEMAS      Comma-separated schemas to sync
  SUPERSET_SYNC_MODELS       Comma-separated model names to sync
  SUPERSET_SYNC_DASHBOARDS   Comma-separated dashboard titles for pull
  DBT_MANIFEST               Path to dbt target/manifest.json
  DBT_EXPOSURES_OUTPUT       Output path for pull YAML
"""

import argparse
import json
import os
import re
import sys
from pathlib import Path
from typing import Any

try:
    import requests
except ImportError:
    sys.exit("Missing dependency: pip install requests")

# ─── Config ───────────────────────────────────────────────────────────────────

_COLUMN_KEEP_FIELDS = {
    "id", "column_name", "verbose_name", "description",
    "type", "filterable", "groupby",
    "is_active", "is_dttm", "python_date_format", "expression", "extra",
}

_METRIC_KEEP_FIELDS = {
    "id", "metric_name", "verbose_name", "description",
    "expression", "metric_type", "extra", "d3format", "warning_text",
}

_DBT_CALC_TO_SQL = {
    "count":          lambda e: f"COUNT({e})",
    "sum":            lambda e: f"SUM({e})",
    "average":        lambda e: f"AVG({e})",
    "count_distinct": lambda e: f"COUNT(DISTINCT {e})",
}

_DBT_CALC_TO_TYPE = {
    "count":          "count",
    "sum":            "sum",
    "average":        "avg",
    "count_distinct": "count_distinct",
    "derived":        "expression",
    "ratio":          "expression",
}


# ─── Superset API client ──────────────────────────────────────────────────────

class SupersetClient:
    def __init__(self, base_url: str, username: str, password: str):
        self.base = base_url.rstrip("/")
        self.session = requests.Session()
        self.session.headers["Content-Type"] = "application/json"
        self._login(username, password)

    def _login(self, username: str, password: str) -> None:
        resp = self.session.post(f"{self.base}/api/v1/security/login", json={
            "username": username,
            "password": password,
            "provider": "db",
            "refresh": True,
        })
        _raise(resp, "Login failed")
        self.session.headers["Authorization"] = f"Bearer {resp.json()['access_token']}"

    def _get_csrf(self) -> str:
        resp = self.session.get(f"{self.base}/api/v1/security/csrf_token/")
        _raise(resp, "CSRF token fetch failed")
        return resp.json()["result"]

    def get(self, path: str, **params) -> Any:
        resp = self.session.get(f"{self.base}{path}", params=params)
        _raise(resp, f"GET {path}")
        return resp.json()

    def put(self, path: str, body: Any) -> Any:
        csrf = self._get_csrf()
        self.session.headers["X-CSRFToken"] = csrf
        resp = self.session.put(f"{self.base}{path}", json=body)
        self.session.headers.pop("X-CSRFToken", None)
        _raise(resp, f"PUT {path}")
        return resp.json()

    def post(self, path: str, body: Any) -> Any:
        csrf = self._get_csrf()
        self.session.headers["X-CSRFToken"] = csrf
        resp = self.session.post(f"{self.base}{path}", json=body)
        self.session.headers.pop("X-CSRFToken", None)
        _raise(resp, f"POST {path}")
        return resp.json()

    def list_datasets(self) -> list[dict]:
        datasets: list[dict] = []
        page = 0
        while True:
            q = json.dumps({"page": page, "page_size": 100})
            data = self.get("/api/v1/dataset/", q=q)
            datasets.extend(data["result"])
            if len(datasets) >= data["count"]:
                break
            page += 1
        return datasets

    def get_dataset(self, ds_id: int) -> dict:
        return self.get(f"/api/v1/dataset/{ds_id}")["result"]

    def update_dataset(self, ds_id: int, payload: dict) -> dict:
        return self.put(f"/api/v1/dataset/{ds_id}", payload)

    def create_dataset(self, database_id: int, schema: str, table_name: str) -> dict:
        return self.post("/api/v1/dataset/", {
            "database": database_id, "schema": schema, "table_name": table_name,
        })

    def refresh_dataset(self, ds_id: int) -> None:
        """Trigger column discovery from the physical table."""
        self.put(f"/api/v1/dataset/{ds_id}/refresh", {})

    def list_databases(self) -> list[dict]:
        data = self.get("/api/v1/database/", q=json.dumps({"page_size": 100}))
        return data.get("result", [])

    def list_dashboards(self) -> list[dict]:
        dashboards: list[dict] = []
        page = 0
        while True:
            q = json.dumps({"page": page, "page_size": 100,
                            "filters": [{"col": "published", "opr": "eq", "value": True}]})
            data = self.get("/api/v1/dashboard/", q=q)
            dashboards.extend(data["result"])
            if len(dashboards) >= data["count"]:
                break
            page += 1
        return dashboards

    def get_dashboard_datasets(self, dash_id: int) -> list[dict]:
        return self.get(f"/api/v1/dashboard/{dash_id}/datasets").get("result", [])


def _raise(resp: requests.Response, context: str) -> None:
    if not resp.ok:
        try:
            detail = resp.json()
        except Exception:
            detail = resp.text[:300]
        raise RuntimeError(f"{context}: HTTP {resp.status_code}\n{json.dumps(detail, indent=2)}")


# ─── dbt manifest helpers ─────────────────────────────────────────────────────

def load_manifest(path: Path) -> dict:
    if not path.exists():
        sys.exit(f"manifest.json not found: {path}\nRun `dbt compile` or `dbt docs generate` first.")
    with open(path) as f:
        return json.load(f)


def get_exposed_models(manifest: dict) -> dict[str, dict]:
    result = {}
    for node_id, node in manifest.get("nodes", {}).items():
        if node.get("resource_type") != "model":
            continue
        if node.get("config", {}).get("meta", {}).get("hidden"):
            continue
        if not node.get("description"):
            continue
        result[node["name"]] = node
    return result


def _is_metricflow(manifest: dict) -> bool:
    """True if the manifest uses the MetricFlow format (dbt 1.6+)."""
    metrics = manifest.get("metrics", {})
    if not metrics:
        return False
    first = next(iter(metrics.values()))
    return "type" in first and "calculation_method" not in first


def _parse_model_ref(ref_str: str) -> str:
    """Extract the model name from ref('model_name') or ref(\"model_name\")."""
    m = re.search(r"ref\(['\"](\w+)['\"]\)", ref_str or "")
    return m.group(1) if m else ""


def _build_semantic_index(manifest: dict) -> dict[str, list[dict]]:
    """Build a {model_name: [superset_metric_dict, ...]} index from dbt semantic models."""
    # measure_name → {agg, expr, label, description, model_name}
    measures: dict[str, dict] = {}
    for sm in manifest.get("semantic_models", {}).values():
        model_name = _parse_model_ref(sm.get("model", ""))
        for m in sm.get("measures", []):
            measures[m["name"]] = {
                "agg": (m.get("agg") or "sum").upper(),
                "expr": m.get("expr") or m["name"],
                "label": m.get("label") or m["name"],
                "description": m.get("description") or "",
                "model_name": model_name,
            }

    index: dict[str, list[dict]] = {}
    for metric in manifest.get("metrics", {}).values():
        mtype = metric.get("type", "simple")
        params = metric.get("type_params", {})

        if mtype == "simple":
            measure_ref = params.get("measure") or {}
            measure_name = measure_ref.get("name", "") if isinstance(measure_ref, dict) else measure_ref
            measure = measures.get(measure_name)
            if not measure:
                continue
            sql = f"{measure['agg']}({measure['expr']})"
            model_name = measure["model_name"]

        elif mtype == "ratio":
            num_ref = params.get("numerator") or {}
            den_ref = params.get("denominator") or {}
            num_name = num_ref.get("name", "") if isinstance(num_ref, dict) else num_ref
            den_name = den_ref.get("name", "") if isinstance(den_ref, dict) else den_ref
            num = measures.get(num_name)
            den = measures.get(den_name)
            if not num:
                continue
            den_sql = f"{den['agg']}({den['expr']})" if den else den_name
            sql = f"SUM({num['expr']}) / NULLIF({den_sql}, 0)"
            model_name = num["model_name"]

        else:
            continue

        index.setdefault(model_name, []).append({
            "metric_name": metric["name"],
            "verbose_name": metric.get("label") or metric["name"],
            "description": metric.get("description") or "",
            "expression": sql,
            "metric_type": "expression",
        })

    return index


def get_dbt_metrics(manifest: dict, model_unique_id: str, model_name: str = "") -> list[dict]:
    """Return Superset-ready metric dicts — supports dbt < 1.6 and MetricFlow 1.6+."""
    if _is_metricflow(manifest):
        if not hasattr(get_dbt_metrics, "_semantic_index"):
            get_dbt_metrics._semantic_index = _build_semantic_index(manifest)
        return get_dbt_metrics._semantic_index.get(model_name, [])

    # Legacy format (dbt < 1.6)
    result = []
    for metric in manifest.get("metrics", {}).values():
        if metric.get("model_unique_id") != model_unique_id:
            continue
        method = metric.get("calculation_method", "derived")
        expr_col = metric.get("expression", "")
        builder = _DBT_CALC_TO_SQL.get(method)
        sql_expr = builder(expr_col) if builder else expr_col
        result.append({
            "metric_name": metric["name"],
            "verbose_name": metric.get("label") or metric["name"],
            "description": metric.get("description") or "",
            "expression": sql_expr,
            "metric_type": _DBT_CALC_TO_TYPE.get(method, "expression"),
        })
    return result


def filter_models_by_tags(models: dict[str, dict], tags_csv: str) -> dict[str, dict]:
    allowed = {t.strip().lower() for t in tags_csv.split(",")}
    return {
        name: node for name, node in models.items()
        if allowed & {t.lower() for t in (
            node.get("tags", []) + node.get("config", {}).get("tags", [])
        )}
    }


# ─── Helpers ──────────────────────────────────────────────────────────────────

def _slugify(title: str, fallback: str) -> str:
    slug = title.lower().replace(" ", "_").replace("-", "_")
    for ch in "()[]{}!@#$%^&*.,;:'/\\":
        slug = slug.replace(ch, "")
    return "_".join(p for p in slug.split("_") if p) or fallback


def _resolve_database_id(client: SupersetClient, explicit_id: int | None) -> int:
    if explicit_id is not None:
        return explicit_id
    dbs = client.list_databases()
    if not dbs:
        sys.exit("No databases found in Superset.")
    if len(dbs) == 1:
        db = dbs[0]
        print(f"  Auto-selected database: [{db['id']}] {db['database_name']}")
        return db["id"]
    print("\nMultiple databases found. Pass --database-id with one of:")
    for db in dbs:
        print(f"  {db['id']:>3}  {db['database_name']}")
    sys.exit("\nRe-run with: dbt-superset-sync push --create-missing --database-id <ID>")


def _merge_columns(
    existing_cols: list[dict],
    dbt_columns: dict,       # {col_name_lower: dbt column dict}
    no_overwrite: bool,
    dbt_column_order: list[str] | None = None,  # ordered col names from dbt YAML
) -> list[dict]:
    """Merge dbt descriptions/verbose_names into Superset columns, respecting dbt column order."""
    updated = []
    for col in existing_cols:
        clean = {k: v for k, v in col.items() if k in _COLUMN_KEEP_FIELDS}
        col_key = col["column_name"].lower()
        dbt_col = dbt_columns.get(col_key)
        if dbt_col:
            dbt_desc = dbt_col.get("description") or ""
            dbt_verbose = dbt_col.get("meta", {}).get("verbose_name") or ""
            if dbt_desc and not (no_overwrite and clean.get("description")):
                clean["description"] = dbt_desc
            if dbt_verbose and not (no_overwrite and clean.get("verbose_name")):
                clean["verbose_name"] = dbt_verbose
        updated.append(clean)

    if dbt_column_order:
        order_index = {name.lower(): i for i, name in enumerate(dbt_column_order)}
        n = len(order_index)
        updated.sort(key=lambda c: order_index.get(c["column_name"].lower(), n))

    return updated


def _merge_metrics(
    existing_metrics: list[dict],
    dbt_metrics: list[dict],
    no_overwrite: bool,
) -> list[dict]:
    """Merge dbt metrics into existing Superset metrics (by metric_name)."""
    existing_by_name = {
        m["metric_name"]: {k: v for k, v in m.items() if k in _METRIC_KEEP_FIELDS}
        for m in existing_metrics
    }
    dbt_by_name = {m["metric_name"]: m for m in dbt_metrics}

    merged: dict[str, dict] = {**existing_by_name}
    for name, dbt_m in dbt_by_name.items():
        if name in merged:
            existing = merged[name]
            if not (no_overwrite and existing.get("description")):
                existing["description"] = dbt_m.get("description") or ""
            if not (no_overwrite and existing.get("verbose_name")):
                existing["verbose_name"] = dbt_m.get("verbose_name") or name
            existing["expression"] = dbt_m["expression"]
        else:
            merged[name] = dbt_m

    return list(merged.values())


# ─── PUSH: dbt → Superset ─────────────────────────────────────────────────────

def cmd_push(args) -> None:
    manifest = load_manifest(args.manifest)
    models = get_exposed_models(manifest)
    print(f"dbt models to sync: {len(models)}")

    client = SupersetClient(args.superset_url, args.username, args.password)
    datasets = client.list_datasets()
    print(f"Superset datasets found: {len(datasets)}")

    # Filters
    if args.schemas:
        allowed = {s.strip().lower() for s in args.schemas.split(",")}
        before = len(models)
        models = {n: m for n, m in models.items()
                  if (m.get("schema") or m.get("config", {}).get("schema") or "").lower() in allowed}
        print(f"  Filter --schemas {args.schemas}: {before} → {len(models)} models")

    if args.models:
        allowed_models = {m.strip().lower() for m in args.models.split(",")}
        before = len(models)
        models = {n: m for n, m in models.items() if n.lower() in allowed_models}
        print(f"  Filter --models {args.models}: {before} → {len(models)} models")

    if args.tags:
        before = len(models)
        models = filter_models_by_tags(models, args.tags)
        print(f"  Filter --tags {args.tags}: {before} → {len(models)} models")

    database_id: int | None = None
    if args.create_missing:
        database_id = _resolve_database_id(client, args.database_id)

    ds_index: dict[str, dict] = {}
    for ds in datasets:
        ds_index[ds["table_name"]] = ds
        ds_index[ds["table_name"].lower()] = ds

    ok = skipped = created = errors = 0

    for model_name, model in models.items():
        ds = ds_index.get(model_name) or ds_index.get(model_name.lower())

        if not ds:
            if not args.create_missing:
                print(f"  ⚠  No Superset dataset for dbt model: {model_name}")
                skipped += 1
                continue

            schema = model.get("schema") or model.get("config", {}).get("schema") or "gold"
            if args.dry_run:
                print(f"  [dry-run] Would create: {schema}.{model_name} in db={database_id}")
                created += 1
                continue
            try:
                result = client.create_dataset(database_id, schema, model_name)
                new_id = result["id"]
                client.refresh_dataset(new_id)
                print(f"  ✚  Created dataset: {schema}.{model_name} (id={new_id})")
                created += 1
                ds = {"id": new_id, "table_name": model_name}
            except RuntimeError as e:
                print(f"  ✗  {model_name}: {e}")
                errors += 1
                if not args.continue_on_error:
                    sys.exit(1)
                continue

        # Full dataset details (columns + existing metrics)
        try:
            ds_detail = client.get_dataset(ds["id"])
        except RuntimeError as e:
            print(f"  ✗  {model_name} (fetch): {e}")
            errors += 1
            if not args.continue_on_error:
                sys.exit(1)
            continue

        # Build dbt column lookup {col_name_lower: dbt_col_dict} + preserve order
        raw_dbt_cols = model.get("columns", {})
        dbt_columns = {col_name.lower(): col for col_name, col in raw_dbt_cols.items()}
        dbt_column_order = list(raw_dbt_cols.keys())

        updated_cols = _merge_columns(
            ds_detail.get("columns", []),
            dbt_columns,
            args.no_overwrite,
            dbt_column_order=dbt_column_order,
        )

        dbt_metrics = get_dbt_metrics(manifest, model["unique_id"], model_name=model_name)
        updated_metrics = _merge_metrics(
            ds_detail.get("metrics", []),
            dbt_metrics,
            args.no_overwrite,
        )

        model_desc = model.get("description") or ""
        if args.no_overwrite and ds_detail.get("description"):
            model_desc = ds_detail["description"]

        payload: dict[str, Any] = {
            "description": model_desc,
            "columns": updated_cols,
        }
        if updated_metrics:
            payload["metrics"] = updated_metrics
        if args.certify:
            payload["certification"] = {
                "certified_by": args.certified_by,
                "details": args.certification_details,
            }

        metric_info = f", {len(dbt_metrics)} metric(s)" if dbt_metrics else ""

        if args.dry_run:
            print(f"  [dry-run] Would update: {model_name} "
                  f"(id={ds['id']}, {len(updated_cols)} cols{metric_info})")
        else:
            try:
                client.update_dataset(ds["id"], payload)
                print(f"  ✓  {model_name} — {len(updated_cols)} cols{metric_info}")
                ok += 1
            except RuntimeError as e:
                print(f"  ✗  {model_name}: {e}")
                errors += 1
                if not args.continue_on_error:
                    sys.exit(1)

    suffix = f", {created} created" if args.create_missing else f", {skipped} skipped (no matching dataset)"
    print(f"\n{'[dry-run] ' if args.dry_run else ''}Results: {ok} updated{suffix}, {errors} errors")


# ─── PULL: Superset → dbt exposures ──────────────────────────────────────────

def cmd_pull(args) -> None:
    client = SupersetClient(args.superset_url, args.username, args.password)
    manifest = load_manifest(args.manifest)
    models = get_exposed_models(manifest)
    model_by_table = set(models.keys())

    dashboards = client.list_dashboards()
    print(f"Published dashboards found: {len(dashboards)}\n")

    allowed_dashboards: set[str] | None = None
    if args.dashboards:
        allowed_dashboards = {d.strip().lower() for d in args.dashboards.split(",")}

    exposures: list[dict] = []

    for dash in dashboards:
        dash_id = dash["id"]
        dash_title = dash.get("dashboard_title", f"dashboard_{dash_id}")

        if allowed_dashboards and dash_title.lower() not in allowed_dashboards:
            continue

        try:
            ds_list = client.get_dashboard_datasets(dash_id)
        except RuntimeError:
            ds_list = []

        depends_on = [
            f"ref('{ds['table_name']}')"
            for ds in ds_list
            if ds.get("table_name") in model_by_table
        ]

        match_str = ", ".join(depends_on) if depends_on else "—"
        print(f"  [{dash_id:>3}]  {dash_title}")
        print(f"         dbt matches: {match_str}")

        if args.list:
            continue

        exposures.append({
            "name": _slugify(dash_title, f"dashboard_{dash_id}"),
            "label": dash_title,
            "type": "dashboard",
            "maturity": "medium",
            "url": f"{args.superset_url}/superset/dashboard/{dash_id}/",
            "depends_on": depends_on,
            "owner": {
                "name": "Analytics",
                "email": os.environ.get(
                    "SUPERSET_OWNER_EMAIL",
                    os.environ.get("SUPERSET_USERNAME", "admin") + "@example.com",
                ),
            },
        })

    if args.list:
        print(f"\nDiscovery mode — no file written.")
        print(f"To select dashboards, set in .env:")
        print(f"  SUPERSET_SYNC_DASHBOARDS=<title1>,<title2>,...")
        return

    if not exposures:
        print("\nNo dashboards to export.")
        return

    output = args.output
    lines = ["version: 2", "", "exposures:"]
    for exp in exposures:
        lines += [
            f"  - name: {exp['name']}",
            f"    label: {json.dumps(exp['label'])}",
            f"    type: {exp['type']}",
            f"    maturity: {exp['maturity']}",
            f"    url: {exp['url']}",
        ]
        if exp["depends_on"]:
            lines.append("    depends_on:")
            lines += [f"      - {d}" for d in exp["depends_on"]]
        else:
            lines.append("    depends_on: []")
        lines += [
            "    owner:",
            f"      name: {exp['owner']['name']}",
            f"      email: {exp['owner']['email']}",
            "",
        ]

    Path(output).write_text("\n".join(lines))
    print(f"\n{len(exposures)} exposure(s) written to: {output}")


# ─── INIT: auto-detect and write .env ─────────────────────────────────────────

def cmd_init(args) -> None:
    env_path = Path(args.env_file)
    existing: dict[str, str] = {}
    if env_path.exists():
        for line in env_path.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, _, v = line.partition("=")
                existing[k.strip()] = v.strip()

    updates: dict[str, str] = {}

    print("Connecting to Superset...")
    client = SupersetClient(args.superset_url, args.username, args.password)

    # Database
    dbs = client.list_databases()
    if not dbs:
        print("  ⚠  No databases found in Superset.")
    elif len(dbs) == 1:
        db = dbs[0]
        updates["SUPERSET_DATABASE_ID"] = str(db["id"])
        print(f"  ✓  Database auto-detected: [{db['id']}] {db['database_name']} → SUPERSET_DATABASE_ID={db['id']}")
    else:
        print("  Multiple databases found:")
        for db in dbs:
            print(f"    {db['id']:>3}  {db['database_name']}")
        print("  → Set SUPERSET_DATABASE_ID=<ID> manually in your .env")

    print("\nReading dbt manifest...")
    manifest = load_manifest(args.manifest)
    models = get_exposed_models(manifest)

    schemas = sorted({
        (m.get("schema") or m.get("config", {}).get("schema") or "").lower()
        for m in models.values()
    } - {""})
    if schemas:
        updates["SUPERSET_SYNC_SCHEMAS"] = ",".join(schemas)
        print(f"  ✓  Schemas: {', '.join(schemas)} → SUPERSET_SYNC_SCHEMAS={updates['SUPERSET_SYNC_SCHEMAS']}")

    model_names = sorted(models.keys())
    if model_names:
        updates["SUPERSET_SYNC_MODELS"] = ",".join(model_names)
        print(f"  ✓  Models ({len(model_names)}): {', '.join(model_names)}")

    all_tags = sorted({
        t.lower()
        for m in models.values()
        for t in (m.get("tags", []) + m.get("config", {}).get("tags", []))
    })
    if all_tags:
        print(f"  ✓  Available tags: {', '.join(all_tags)}")
        print(f"     → Use --tags or SUPERSET_SYNC_TAGS to filter")
        existing["#SUPERSET_SYNC_TAGS"] = ",".join(all_tags)
    else:
        print(f"  ℹ  No tags found in manifest")

    # Certification defaults (commented out — optional)
    existing["#SUPERSET_CERTIFIED_BY"] = existing.get("#SUPERSET_CERTIFIED_BY", "dbt")
    existing["#SUPERSET_CERTIFICATION_DETAILS"] = existing.get(
        "#SUPERSET_CERTIFICATION_DETAILS",
        "Trusted source of truth — managed by dbt-superset-sync",
    )
    print(f"  ✓  Certification variables added to .env (commented out)")

    # Dashboards discovery
    dashboards = client.list_dashboards()
    if dashboards:
        model_by_table = set(models.keys())
        print(f"\nPublished dashboards ({len(dashboards)}):")
        dash_titles = []
        for dash in dashboards:
            dash_id = dash["id"]
            title = dash.get("dashboard_title", f"dashboard_{dash_id}")
            try:
                ds_list = client.get_dashboard_datasets(dash_id)
            except RuntimeError:
                ds_list = []
            matches = [ds["table_name"] for ds in ds_list if ds.get("table_name") in model_by_table]
            match_str = ", ".join(matches) if matches else "—"
            print(f"  [{dash_id:>3}]  {title}  →  {match_str}")
            dash_titles.append(title)

        existing["#SUPERSET_SYNC_DASHBOARDS"] = ",".join(dash_titles)
        print(f"\n  → SUPERSET_SYNC_DASHBOARDS added to .env (commented out)")

    # Write .env
    merged = {**existing, **updates}
    lines: list[str] = []
    for k in existing:
        if k.startswith("#"):
            lines.append(f"#{k[1:]}={existing[k]}")
        else:
            lines.append(f"{k}={merged[k]}")
    for k, v in updates.items():
        if k not in existing:
            lines.append(f"{k}={v}")

    env_path.write_text("\n".join(lines) + "\n")
    print(f"\n✓  {len(updates)} variable(s) written to {env_path}")


# ─── CLI ──────────────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(
        description="Sync dbt descriptions ↔ Superset datasets",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )

    # Shared args
    for flag, env, default, help_text in [
        ("--superset-url", "SUPERSET_URL", "http://localhost:8088", "Superset base URL"),
        ("--username",     "SUPERSET_USERNAME", "admin",            "Superset username"),
        ("--password",     "SUPERSET_PASSWORD", "",                 "Superset password"),
    ]:
        parser.add_argument(flag, default=os.environ.get(env, default), help=f"{help_text} (env: {env})")

    parser.add_argument(
        "--manifest", type=Path,
        default=Path(os.environ.get("DBT_MANIFEST", "target/manifest.json")),
        help="Path to dbt target/manifest.json (env: DBT_MANIFEST)",
    )

    sub = parser.add_subparsers(dest="command", required=True)

    # ── init ──
    init_p = sub.add_parser("init", help="Auto-detect Superset/dbt settings and write .env")
    init_p.add_argument("--env-file", default=".env", help=".env file to update (default: .env)")

    # ── push ──
    push_p = sub.add_parser("push", help="Push dbt descriptions → Superset datasets")
    push_p.add_argument("--dry-run",          action="store_true", help="Preview changes without writing")
    push_p.add_argument("--create-missing",   action="store_true", help="Create Superset datasets for missing dbt models")
    push_p.add_argument("--no-overwrite",     action="store_true", help="Skip fields already filled in Superset")
    push_p.add_argument("--certify",          action="store_true", help="Mark datasets as certified")
    push_p.add_argument("--certified-by",
        default=os.environ.get("SUPERSET_CERTIFIED_BY", "dbt"),
        help="Certification author (env: SUPERSET_CERTIFIED_BY, default: dbt)")
    push_p.add_argument("--certification-details",
        default=os.environ.get("SUPERSET_CERTIFICATION_DETAILS", "Trusted source of truth — managed by dbt-superset-sync"),
        help="Certification details text (env: SUPERSET_CERTIFICATION_DETAILS)")
    push_p.add_argument("--continue-on-error", action="store_true", help="Continue on per-model errors instead of aborting")
    push_p.add_argument("--schemas",
        default=os.environ.get("SUPERSET_SYNC_SCHEMAS"),
        help="dbt schemas to sync, comma-separated (env: SUPERSET_SYNC_SCHEMAS)")
    push_p.add_argument("--models",
        default=os.environ.get("SUPERSET_SYNC_MODELS"),
        help="dbt model names to sync, comma-separated (env: SUPERSET_SYNC_MODELS)")
    push_p.add_argument("--tags",
        default=os.environ.get("SUPERSET_SYNC_TAGS"),
        help="dbt tags to filter on, comma-separated (env: SUPERSET_SYNC_TAGS)")
    push_p.add_argument("--database-id", type=int,
        default=int(os.environ["SUPERSET_DATABASE_ID"]) if os.environ.get("SUPERSET_DATABASE_ID") else None,
        help="Superset database ID for dataset creation (env: SUPERSET_DATABASE_ID)")

    # ── pull ──
    pull_p = sub.add_parser("pull", help="Pull Superset dashboards → dbt exposures YAML")
    pull_p.add_argument("--output",
        default=os.environ.get("DBT_EXPOSURES_OUTPUT", "models/marts/_exposures.yml"),
        help="Output YAML file path (env: DBT_EXPOSURES_OUTPUT)")
    pull_p.add_argument("--list", action="store_true",
        help="Discovery mode: list dashboards without writing any file")
    pull_p.add_argument("--dashboards",
        default=os.environ.get("SUPERSET_SYNC_DASHBOARDS"),
        help="Dashboard titles to export, comma-separated (env: SUPERSET_SYNC_DASHBOARDS)")

    args = parser.parse_args()

    if args.command != "init" and not args.password:
        sys.exit("SUPERSET_PASSWORD not set. Use --password or set the env var.")

    if args.command == "init":
        cmd_init(args)
    elif args.command == "push":
        cmd_push(args)
    elif args.command == "pull":
        cmd_pull(args)


if __name__ == "__main__":
    main()
