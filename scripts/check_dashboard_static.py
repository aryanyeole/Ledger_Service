"""Static checks of the provisioned Ledger overview dashboard (D-184). Standard library only; run in CI's
observability job and locally:

    python scripts/check_dashboard_static.py

1. infra/grafana/dashboards/ledger-overview.json parses as JSON.
2. Its uid is "ledger-overview", its title "Ledger overview", schemaVersion 42, editable false, default range
   now-15m to now, refresh 10s, and it has no top-level id or version (Grafana assigns them).
3. Panels are flat (no rows holding panels); every panel has a non-empty title, unique across the dashboard, and at
   least one target with an expression.
4. Every datasource reference in a panel or target is {"type": "prometheus", "uid": "prometheus"} (never a datasource
   name); the only annotation is Grafana's built-in one.
5. No panel expression contains kafka_consumergroup_lag (D-169: the dashboard reads ledger:settlement_lag:*), and in
   infra/prometheus/rules/*.yml the raw series appears only in the rule recording ledger:settlement_lag:partition.
6. Every required panel title is present.
7. Every template in docs/observability/measurements.md tagged with a panel appears, with W = $__rate_interval, as
   one of that panel's expressions (D-184: the panel draws the template the Measured row is measured from).
8. The dashboard provider (infra/grafana/provisioning/dashboards/ledger.yml) sets allowUiUpdates: false.
Exit 0 when every check passed, 1 otherwise.
"""
import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
UID = "ledger-overview"
TITLE = "Ledger overview"
SCHEMA_VERSION = 42
DATASOURCE = {"type": "prometheus", "uid": "prometheus"}
RAW_LAG = "kafka_consumergroup_lag"
LAG_RULE = "ledger:settlement_lag:partition"
REQUIRED_TITLES = [
    "API: request rate, 5xx rate and latency by route",
    "Account lock wait by operation",
    "Authorize → terminal and record duration by outcome",
    "Settlement lag (derived)",
    "Outbox backlog",
    "Reconciliation: drift, freshness, run age",
    "Oldest AUTHORIZED payment age",
    "Dead letters and retries by error_class (since worker start)",
    "Idempotency fast path",
    "Balance cache",
    "Hikari connections",
    "SLOs: error budget and burn rates",
    "Firing alerts",
    "Versions",
]
BUILTIN_ANNOTATION_DATASOURCE = {"type": "grafana", "uid": "-- Grafana --"}

results = []


def check(name, ok, detail=""):
    results.append((name, bool(ok), detail))


def norm(expr):
    return " ".join(expr.split())


def datasource_refs(node, path):
    """Every (path, value) of a "datasource" key under node."""
    if isinstance(node, dict):
        for k, v in node.items():
            if k == "datasource":
                yield f"{path}/datasource", v
            yield from datasource_refs(v, f"{path}/{k}")
    elif isinstance(node, list):
        for i, v in enumerate(node):
            yield from datasource_refs(v, f"{path}[{i}]")


def templates(text):
    """(name, panel or None, expression) for each ```promql block whose first line is '# template: <name>[; panel: <title>]'."""
    out = []
    for block in re.findall(r"```promql\n(.*?)```", text, flags=re.S):
        lines = [ln.strip() for ln in block.strip().splitlines()]
        m = re.fullmatch(r"#\s*template:\s*([A-Za-z0-9_]+)(?:;\s*panel:\s*(.+))?", lines[0]) if lines else None
        if not m:
            continue
        out.append((m.group(1), m.group(2).strip() if m.group(2) else None, " ".join(lines[1:])))
    return out


def rules_owning(path, needle):
    """For every non-comment line of a rules file containing needle, the record/alert name of the rule it's in."""
    owners = []
    current = None
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        m = re.match(r"-?\s*(record|alert):\s*(\S+)", stripped)
        if m:
            current = m.group(2)
        if stripped.startswith("#"):
            continue
        if needle in line.split(" #", 1)[0]:
            owners.append(current)
    return owners


def main():
    sys.stdout.reconfigure(encoding="utf-8")  # panel titles carry "→"; a Windows console defaults to cp1252
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--dashboard", type=Path, default=ROOT / "infra/grafana/dashboards/ledger-overview.json")
    p.add_argument("--measurements", type=Path, default=ROOT / "docs/observability/measurements.md")
    p.add_argument("--rules-dir", type=Path, default=ROOT / "infra/prometheus/rules")
    p.add_argument("--provider", type=Path, default=ROOT / "infra/grafana/provisioning/dashboards/ledger.yml")
    a = p.parse_args()

    # 1
    try:
        d = json.loads(a.dashboard.read_text(encoding="utf-8"))
        check("dashboard JSON parses", isinstance(d, dict), str(a.dashboard))
    except (OSError, ValueError) as e:
        check("dashboard JSON parses", False, f"{a.dashboard}: {e}")
        return report()

    # 2
    settings = {
        "uid": (d.get("uid"), UID),
        "title": (d.get("title"), TITLE),
        "schemaVersion": (d.get("schemaVersion"), SCHEMA_VERSION),
        "editable": (d.get("editable"), False),
        "time": (d.get("time"), {"from": "now-15m", "to": "now"}),
        "refresh": (d.get("refresh"), "10s"),
    }
    wrong = [f"{k}={v!r} (want {w!r})" for k, (v, w) in settings.items() if v != w]
    wrong += [f"top-level {k} present" for k in ("id", "version") if k in d]
    check("uid, title, schemaVersion, editable, range and refresh as fixed", not wrong,
          "; ".join(wrong) or f"uid {UID}, title {TITLE!r}, schemaVersion {SCHEMA_VERSION}, editable false, now-15m, 10s")

    panels = d.get("panels") or []
    # 3
    nested = [pn.get("title") for pn in panels if pn.get("panels")]
    titles = [pn.get("title") or "" for pn in panels]
    untitled = [i for i, t in enumerate(titles) if not t.strip()]
    dupes = sorted({t for t in titles if titles.count(t) > 1 and t})
    no_expr = [pn.get("title") or f"panel {i}" for i, pn in enumerate(panels)
               if not pn.get("targets") or any(not (t.get("expr") or "").strip() for t in pn["targets"])]
    check("panels flat, titled, unique, each with expressions",
          panels and not nested and not untitled and not dupes and not no_expr,
          f"{len(panels)} panels; nested: {nested or 'none'}; untitled: {untitled or 'none'}; "
          f"duplicate titles: {dupes or 'none'}; without an expression: {no_expr or 'none'}")

    # 4
    bad_ds = [f"{path}={v!r}" for path, v in datasource_refs(panels, "panels") if v != DATASOURCE]
    targets_without = [f"{pn.get('title')}/{t.get('refId')}" for pn in panels for t in pn.get("targets") or []
                       if "datasource" not in t]
    panels_without = [pn.get("title") for pn in panels if "datasource" not in pn]
    ann = (d.get("annotations") or {}).get("list") or []
    bad_ann = [x for x in ann if not (x.get("builtIn") == 1 and x.get("datasource") == BUILTIN_ANNOTATION_DATASOURCE)]
    check('every panel and target on datasource uid "prometheus"',
          not bad_ds and not targets_without and not panels_without and not bad_ann,
          f"{sum(len(pn.get('targets') or []) for pn in panels)} targets; other references: {bad_ds or 'none'}; "
          f"targets without one: {targets_without or 'none'}; panels without one: {panels_without or 'none'}; "
          f"annotations other than the built-in: {len(bad_ann)}")

    # 5
    exprs = [(pn.get("title"), t.get("refId"), t.get("expr") or "") for pn in panels for t in pn.get("targets") or []]
    raw = [f"{title}/{ref}" for title, ref, e in exprs if RAW_LAG in e]
    check(f"no dashboard expression reads {RAW_LAG}", not raw, f"found in: {raw or 'none'}")
    owners = {}
    for f in sorted(a.rules_dir.glob("*.yml")):
        for o in rules_owning(f, RAW_LAG):
            owners.setdefault(f"{f.name}:{o}", 0)
            owners[f"{f.name}:{o}"] += 1
    ok_owner = list(owners) == [f"recording.yml:{LAG_RULE}"]
    check(f"{RAW_LAG} appears only in the rule recording {LAG_RULE}", ok_owner,
          f"rules reading it: {owners or 'none'}")

    # 6
    missing = [t for t in REQUIRED_TITLES if t not in titles]
    extra = [t for t in titles if t not in REQUIRED_TITLES]
    check("every required panel title present", not missing,
          f"{len(REQUIRED_TITLES)} required; missing: {missing or 'none'}; others: {extra or 'none'}")

    # 7
    try:
        tpls = templates(a.measurements.read_text(encoding="utf-8"))
    except OSError as e:
        tpls = []
        check("measurements.md readable", False, str(e))
    tagged = [t for t in tpls if t[1]]
    by_title = {pn.get("title"): [norm(t.get("expr") or "") for t in pn.get("targets") or []] for pn in panels}
    unmatched = []
    for name, panel, expr in tagged:
        want = norm(re.sub(r"\[W\]", "[$__rate_interval]", expr))
        if want not in by_title.get(panel, []):
            unmatched.append(f"{name} (panel {panel!r}{'' if panel in by_title else ', no such panel'})")
    check("each panel-tagged measurement template is that panel's expression", tagged and not unmatched,
          f"{len(tpls)} templates, {len(tagged)} tagged with a panel ({', '.join(t[0] for t in tagged)}); "
          f"not found: {unmatched or 'none'}")

    # 8
    try:
        prov = a.provider.read_text(encoding="utf-8")
        allow = re.findall(r"^\s*allowUiUpdates:\s*(\S+)", prov, flags=re.M)
    except OSError as e:
        allow = [f"unreadable: {e}"]
    check("dashboard provider sets allowUiUpdates: false", allow == ["false"], f"allowUiUpdates values: {allow}")

    return report()


def report():
    for name, ok, detail in results:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f": {detail}" if detail else ""))
    failed = sum(1 for _, ok, _ in results if not ok)
    print(f"{len(results)} checks, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
