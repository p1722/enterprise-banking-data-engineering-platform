"""PostgreSQL dimension merge helpers for SCD Type 1 and Type 2 dimensions."""

from __future__ import annotations

SCD1_MERGES = {
    "branch": {
        "target": "dim_branch", "stage": "stg_branch", "key": "branch_id",
        "columns": ("branch_id", "branch_name", "branch_city", "branch_state", "branch_code"),
        "expressions": ("branch_id", "branch_name", "branch_city", "branch_state", "branch_code"),
    },
    "merchant": {
        "target": "dim_merchant", "stage": "stg_merchant", "key": "merchant_id",
        "columns": ("merchant_id", "merchant_name", "merchant_category", "merchant_location", "merchant_status"),
        "expressions": ("merchant_id", "merchant_name", "merchant_category", "merchant_location", "merchant_status"),
    },
    "account": {
        "target": "dim_account", "stage": "stg_account", "key": "account_id",
        "columns": ("account_id", "customer_id", "account_type", "account_balance", "account_opening_date", "branch_id", "account_status"),
        "expressions": ("account_id", "customer_id", "account_type", "account_balance::NUMERIC", "account_opening_date::DATE", "branch_id", "account_status"),
    },
}


def merge_scd1(cursor, dimension: str) -> None:
    """Overwrite the current dimension attribute set for each business key."""
    if dimension not in SCD1_MERGES:
        raise ValueError(f"Unknown SCD Type 1 dimension: {dimension}")
    try:
        from psycopg import sql
    except ImportError as exc:
        raise RuntimeError("Install PostgreSQL support with requirements-warehouse.txt") from exc
    config = SCD1_MERGES[dimension]
    columns = config["columns"]
    expressions = config["expressions"]
    key = config["key"]
    identifiers = sql.SQL(", ").join(map(sql.Identifier, columns))
    expression_list = sql.SQL(", ").join(sql.SQL(expression) for expression in expressions)
    update = sql.SQL(", ").join(
        sql.SQL("{}=EXCLUDED.{}").format(sql.Identifier(column), sql.Identifier(column))
        for column in columns if column != key
    )
    cursor.execute(
        sql.SQL("INSERT INTO {} ({}) SELECT DISTINCT ON ({}) {} FROM {} WHERE {} IS NOT NULL ORDER BY {} ON CONFLICT ({}) DO UPDATE SET {}")
        .format(
            sql.Identifier(config["target"]), identifiers, sql.Identifier(key), expression_list,
            sql.Identifier(config["stage"]), sql.Identifier(key), sql.Identifier(key), sql.Identifier(key), update,
        )
    )


def merge_customer_scd2(cursor) -> None:
    """Preserve changed customer versions and close the prior current row."""
    cursor.execute("CALL merge_dim_customer_scd2()")
