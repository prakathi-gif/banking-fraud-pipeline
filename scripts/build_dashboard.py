"""Builds dashboard/fraud_pipeline.lvdash.json, which can be imported into Databricks."""
import json, sys
from pathlib import Path

BLUE, ORANGE = sys.argv[1], sys.argv[2]
datasets, layout = [], []

def dataset(name, sql):
    datasets.append({"name": name, "displayName": name, "queryLines": [l + "\n" for l in sql.strip().splitlines()]})

def add(name, x, y, w, h, body):
    layout.append({"widget": {"name": name, **body}, "position": {"x": x, "y": y, "width": w, "height": h}})

def query(ds, fields):
    return [{"name": "main_query", "query": {"datasetName": ds, "disaggregated": True,
             "fields": [{"name": f, "expression": f"`{f}`"} for f in fields]}}]

def text(name, y, h, lines):
    add(name, 0, y, 6, h, {"multilineTextboxSpec": {"lines": lines}})

def counter(name, x, y, field, title, fmt=None):
    value = {"fieldName": field, "displayName": title}
    if fmt: value["format"] = fmt
    add(name, x, y, 2, 2, {"queries": query("headline", [field]), "spec": {
        "version": 2, "widgetType": "counter", "encodings": {"value": value},
        "frame": {"showTitle": True, "title": title}}})

def bar(name, x, y, w, h, ds, cat, val, title, cat_title, val_title, series=None, colors=None, fmt=None, desc=None):
    enc = {"x": {"fieldName": cat, "scale": {"type": "categorical"}, "displayName": cat_title},
           "y": {"fieldName": val, "scale": {"type": "quantitative"}, "displayName": val_title}}
    if fmt: enc["y"]["format"] = fmt
    fields, spec = [cat, val], {"version": 3, "widgetType": "bar", "encodings": enc}
    if series:
        fields.append(series)
        enc["color"] = {"fieldName": series, "displayName": series.capitalize(), "scale": {
            "type": "categorical", "mappings": [{"value": v, "color": c} for v, c in colors]}}
        enc["label"] = {"show": True}
        spec["mark"] = {"layout": "group"}
    else:
        spec["mark"] = {"colors": [BLUE]}
    spec["frame"] = {"showTitle": True, "title": title, "showDescription": bool(desc), "description": desc or ""}
    add(name, x, y, w, h, {"queries": query(ds, fields), "spec": spec})

PCT = {"type": "number-percent", "decimalPlaces": {"type": "exact", "places": 1}}

dataset("headline", """
SELECT
  (SELECT count(*) FROM fraud_pipeline.silver.transactions) AS clean_transactions,
  (SELECT count(*) FROM fraud_pipeline.gold.fraud_alerts a
     JOIN fraud_pipeline.gold.fraud_rules r USING (rule_id, rule_version) WHERE r.is_active) AS active_alerts,
  (SELECT count(*) FROM fraud_pipeline.silver.quarantine WHERE status = 'open') AS open_quarantine,
  (SELECT precision FROM fraud_pipeline.ops.rule_test_results
     WHERE period = 'test' AND rule_version = 2 AND rule_id = 'ALL RULES') AS test_precision,
  (SELECT recall FROM fraud_pipeline.ops.rule_test_results
     WHERE period = 'test' AND rule_version = 2 AND rule_id = 'ALL RULES') AS test_recall,
  (SELECT count_if(passed) / count(passed) FROM fraud_pipeline.ops.reliability_results) AS tests_passed
""")
dataset("monthly", """
SELECT date_format(trans_date, 'yyyy-MM') AS month, sum(transactions) AS transactions,
  sum(flagged_transactions) AS flagged
FROM fraud_pipeline.gold.daily_summary GROUP BY 1 ORDER BY 1
""")
dataset("bad_rows", """
SELECT replace(issue, '_', ' ') AS issue, 'Added' AS stage, sum(added) AS row_count
FROM fraud_pipeline.ops.added_vs_caught GROUP BY ALL
UNION ALL
SELECT replace(issue, '_', ' '), 'Handled', sum(caught)
FROM fraud_pipeline.ops.added_vs_caught GROUP BY ALL
""")
dataset("rule_quality", """
SELECT concat('Version ', rule_version) AS version, 'Precision' AS measure, precision AS score
FROM fraud_pipeline.ops.rule_test_results WHERE period = 'test' AND rule_id = 'ALL RULES'
UNION ALL
SELECT concat('Version ', rule_version), 'Recall', recall
FROM fraud_pipeline.ops.rule_test_results WHERE period = 'test' AND rule_id = 'ALL RULES'
""")
dataset("latest_alerts", """
SELECT a.trans_ts, concat('****', c.card_last4) AS card, a.merchant, a.amount,
  concat(a.rule_id, ' v', a.rule_version) AS rule
FROM fraud_pipeline.gold.fraud_alerts a
JOIN fraud_pipeline.gold.fraud_rules r USING (rule_id, rule_version)
JOIN fraud_pipeline.gold.customers c ON a.card_id = c.card_id
WHERE r.is_active ORDER BY a.trans_ts DESC LIMIT 100
""")

text("intro", 0, 2, ["## Banking fraud detection pipeline\n",
    "Synthetic card data (Sparkov, Kaggle), January 2019 to December 2020. Bad rows were added on purpose to test the pipeline."])
counter("k1", 0, 2, "clean_transactions", "Clean transactions")
counter("k2", 2, 2, "active_alerts", "Alerts from active rules")
counter("k3", 4, 2, "open_quarantine", "Rows waiting in quarantine")
counter("k4", 0, 4, "test_precision", "Precision, July to December 2020", PCT)
counter("k5", 2, 4, "test_recall", "Recall, July to December 2020", PCT)
counter("k6", 4, 4, "tests_passed", "Reliability checks passed", PCT)
bar("c1", 0, 6, 3, 6, "monthly", "month", "transactions", "Transactions per month", "Month", "Transactions")
bar("c2", 3, 6, 3, 6, "monthly", "month", "flagged", "Transactions flagged per month", "Month", "Flagged transactions")
bar("c3", 0, 12, 3, 6, "bad_rows", "issue", "row_count", "Test rows added and handled correctly", "Issue", "Rows",
    "stage", [("Added", BLUE), ("Handled", ORANGE)],
    desc="Handled means quarantined, skipped as a copy, or (for late rows) loaded.")
bar("c4", 3, 12, 3, 6, "rule_quality", "version", "score", "Rule quality on unseen months", "Rules", "Score",
    "measure", [("Precision", BLUE), ("Recall", ORANGE)], PCT,
    "Version 1: four starting guesses. Version 2: chosen on earlier months.")
cols = [("trans_ts", "Time"), ("card", "Card"), ("merchant", "Merchant"), ("amount", "Amount"), ("rule", "Rule")]
add("t1", 0, 18, 6, 7, {"queries": query("latest_alerts", [c for c, _ in cols]), "spec": {
    "version": 2, "widgetType": "table",
    "encodings": {"columns": [{"fieldName": c, "displayName": t} for c, t in cols]},
    "frame": {"showTitle": True, "title": "Latest alerts"}}})

out = {"datasets": datasets, "pages": [{"name": "overview", "displayName": "Overview",
       "pageType": "PAGE_TYPE_CANVAS", "layout": layout}]}
Path("dashboard/fraud_pipeline.lvdash.json").write_text(json.dumps(out, indent=2), encoding="utf-8")
print("widgets:", len(layout), "datasets:", len(datasets))
