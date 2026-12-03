"""Whitelisted DQ rule types for agent proposals.

Contract: an agent proposal is validated by validate_proposal and stored in obs.dq_rules
with status 'pending'. After engineer approval (status 'approved') check_sales runs the rule
over the current batch via run_rules. Every rule returns the number of violating rows;
threshold is the allowed number of violations, so a metric above zero blocks publishing.
"""

ALLOWED_ASSETS = {"staging.sales": ("sale_id", "customer_id", "receipt_no", "sold_at", "store_id",
                                    "amount", "payment_type_id", "paid_total", "second_method",
                                    "second_amount", "sales_channel"),
                  "staging.sale_items": ("sale_id", "line_no", "product_id", "quantity",
                                         "unit_price", "sold_at")}

RULE_TYPES = ("not_null", "unique", "accepted_values", "non_negative", "foreign_key",
              "schema_has_columns")

# Для foreign_key: колонка staging → справочник dwh с одноимённой колонкой.
REFERENCES = {"payment_type_id": "dwh.payment_types", "customer_id": "dwh.customers",
              "product_id": "dwh.products", "store_id": "dwh.stores"}


def validate_proposal(spec):
    if not isinstance(spec, dict):
        raise ValueError("Предложение правила должно быть объектом JSON")
    asset = spec.get("asset")
    if asset not in ALLOWED_ASSETS:
        raise ValueError(f"Недопустимый актив правила: {asset!r}")
    rule_type = spec.get("rule_type")
    if rule_type not in RULE_TYPES:
        raise ValueError(f"Недопустимый тип правила: {rule_type!r}")
    params = spec.get("params")
    if not isinstance(params, dict):
        raise ValueError("Параметры правила должны быть объектом")
    column = spec.get("column")
    if rule_type == "schema_has_columns":
        columns = params.get("columns")
        if not isinstance(columns, list) or not 1 <= len(columns) <= 20:
            raise ValueError("schema_has_columns требует список columns из 1–20 имён")
        if not all(isinstance(name, str) and name in ALLOWED_ASSETS[asset] for name in columns):
            raise ValueError("Недопустимая колонка в schema_has_columns")
        column = None
    else:
        if not isinstance(column, str) or column not in ALLOWED_ASSETS[asset]:
            raise ValueError(f"Недопустимая колонка {column!r} для {asset}")
    if rule_type == "accepted_values":
        values = params.get("values")
        if not isinstance(values, list) or not 1 <= len(values) <= 50:
            raise ValueError("accepted_values требует список values из 1–50 значений")
        if not all(isinstance(value, (str, int, float, bool)) for value in values):
            raise ValueError("Значения в accepted_values должны быть строками или числами")
    if rule_type == "foreign_key":
        if column not in REFERENCES:
            raise ValueError(f"Для {column!r} нет справочника, допустимы: {', '.join(REFERENCES)}")
    unknown = set(params) - {"columns", "values"}
    if unknown:
        raise ValueError(f"Неизвестные параметры правила: {sorted(unknown)}")
    threshold = spec.get("threshold", 0)
    if isinstance(threshold, bool) or not isinstance(threshold, int) or not 0 <= threshold <= 1_000_000:
        raise ValueError("Порог threshold должен быть целым числом от 0 до 1 000 000")
    return {"asset": asset,
            "column_name": column,
            "rule_type": rule_type,
            "params": params,
            "threshold": threshold}


def render_rule_sql(asset, column, rule_type):
    batch = "%(batch_id)s"
    if rule_type == "not_null":
        return f"SELECT count(*) FROM {asset} WHERE batch_id={batch} AND {column} IS NULL"
    if rule_type == "unique":
        return (f"SELECT coalesce(sum(cnt-1),0) FROM "
                f"(SELECT count(*) cnt FROM {asset} WHERE batch_id={batch} GROUP BY {column}) duplicates")
    if rule_type == "accepted_values":
        return (f"SELECT count(*) FROM {asset} WHERE batch_id={batch} "
                f"AND ({column} IS NULL OR NOT ({column} = ANY(%(values)s)))")
    if rule_type == "non_negative":
        return f"SELECT count(*) FROM {asset} WHERE batch_id={batch} AND {column} < 0"
    if rule_type == "foreign_key":
        return (f"SELECT count(*) FROM {asset} AS s WHERE batch_id={batch} AND s.{column} IS NOT NULL "
                f"AND NOT EXISTS (SELECT 1 FROM {REFERENCES[column]} AS t WHERE t.{column}=s.{column})")
    return ("SELECT count(*) FROM information_schema.columns "
            "WHERE table_schema=%(schema)s AND table_name=%(table)s AND column_name = ANY(%(columns)s)")


def run_rules(cur, batch_id):
    """Execute approved rules for the batch and return their violation metrics."""
    cur.execute("""SELECT rule_id,asset,column_name,rule_type,params,threshold
                   FROM obs.dq_rules WHERE status='approved' ORDER BY rule_id""")
    metrics = {}
    for rule_id, asset, column, rule_type, params, threshold in cur.fetchall():
        if rule_type == "schema_has_columns":
            schema, _, table = asset.partition(".")
            args = {"schema": schema, "table": table, "columns": params["columns"]}
        else:
            args = {"batch_id": batch_id, "values": params.get("values", [])}
        cur.execute(render_rule_sql(asset, column, rule_type), args)
        count = cur.fetchone()[0]
        if rule_type == "schema_has_columns":
            count = len(params["columns"]) - count
        label = column or ",".join(params["columns"])
        metrics[f"rule:{rule_id}:{rule_type}:{label}"] = max(0, count - threshold)
    return metrics
