import sys
import boto3
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from pyspark.context import SparkContext
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.errors import AnalysisException

# ==============================================================================
# CONFIGURATION — Adjust bucket/connection names if needed
# ==============================================================================
REGION = "us-east-1"
SILVER_BUCKET = "nandy-pricepulse-silver"
GOLD_BUCKET = "nandy-pricepulse-gold"
SILVER_DB = "pricepulse_silver"
GOLD_DB = "pricepulse_gold"

REDSHIFT_CONN_NAME = "pricepulse-redshift-conn"
REDSHIFT_SCHEMA = "gold"
REDSHIFT_TEMP_DIR = f"s3://{GOLD_BUCKET}/pricepulse/temp/redshift_staging/"

DATE_START = "2024-01-01"
DATE_END = "2027-12-31"
MAX_SK_MOD = 9223372036854775807

DIM_ORDER = [
    "gold_dim_date",
    "gold_dim_suppliers",
    "gold_dim_customers",
    "gold_dim_stores",
    "gold_dim_promotions",
    "gold_dim_products",
]

FACT_ORDER = [
    "gold_fact_orders",
    "gold_fact_sales",
    "gold_fact_payments",
    "gold_fact_returns",
    "gold_fact_inventory",
    "gold_fact_competitor",
    "gold_fact_price_changes",
]

# Rows that are gone from the source are deleted, but old sales still need the names of old products and stores
KEPT_AS_INACTIVE = ["gold_dim_products", "gold_dim_stores"]
# The price sync writes these straight to Redshift. They are never in S3, so this job must not delete them
APP_ROWS = {
    "gold_fact_price_changes": "SUBSTRING(price_change_id, 1, 5) IN ('SYNC-', 'UNDO-')",
    "gold_fact_competitor": "SUBSTRING(observation_id, 1, 4) = 'WEB-'",
}
# A larger share of a table is more likely a broken file than a real change. Allow it for one run with --allow_large_delete true
MAX_DELETE_PCT = 10
allow_large_delete = False


# An unknown ID leaves its key empty. The job fails if a larger share of a table has one. Change the limits for one run with
# --max_unknown_pct (facts) and --max_unknown_pct_reference (the suppliers of the products)
max_unknown_pct = 1.0
max_unknown_pct_reference = 0.0


def configure_spark(spark):
    # Every run rebuilds whole tables, so replace all date folders; "dynamic" would leave stale copies behind
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "static")
    spark.conf.set("spark.sql.session.timeZone", "UTC")


def sk_expr(col_expr):
    """Deterministic non-negative BIGINT surrogate key across reruns."""
    return F.pmod(F.xxhash64(F.trim(col_expr)), F.lit(MAX_SK_MOD)).cast("long")


def guest_or_customer_sk(is_guest):
    """-1 for a guest. An unknown customer gets no key, so it is not mistaken for a guest."""
    return F.when(is_guest, F.lit(-1)).otherwise(F.col("customer_sk")).cast("long")


def read_silver_table(name: str) -> DataFrame:
    return spark.read.parquet(f"{silver_root}/{name}/")


# {table: rows} for the tables of this run, which are not in S3 yet
built = {}


def read_gold_table(name: str) -> DataFrame:
    return built[name] if name in built else spark.read.parquet(f"{gold_root}/{name}/")


def sync_gold_catalog(df: DataFrame, table_name: str, location: str, partition_cols: list = None):
    partition_cols = partition_cols or []
    part_set = set(partition_cols)
    cols = [
        {"Name": f.name, "Type": f.dataType.simpleString()}
        for f in df.schema.fields
        if f.name not in part_set
    ]
    part_keys = [
        {"Name": f.name, "Type": f.dataType.simpleString()}
        for f in df.schema.fields
        if f.name in part_set
    ]
    table_input = {
        "Name": table_name,
        "TableType": "EXTERNAL_TABLE",
        "Parameters": {
            "classification": "parquet",
            "compressionType": "snappy",
            "EXTERNAL": "TRUE",
        },
        "StorageDescriptor": {
            "Columns": cols,
            "Location": location,
            "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
            "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
            "SerdeInfo": {
                "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                "Parameters": {"serialization.format": "1"},
            },
            "Compressed": True,
        },
        "PartitionKeys": part_keys,
    }
    try:
        glue_client.get_table(DatabaseName=gold_db, Name=table_name)
        glue_client.update_table(DatabaseName=gold_db, TableInput=table_input)
    except glue_client.exceptions.EntityNotFoundException:
        glue_client.create_table(DatabaseName=gold_db, TableInput=table_input)

    if partition_cols:
        spark.sql(f"MSCK REPAIR TABLE {gold_db}.{table_name} SYNC PARTITIONS")


def upsert_to_redshift(df: DataFrame, table_name: str, merge_key: str):
    if not write_redshift:
        return
    target_fqn = f"{REDSHIFT_SCHEMA}.{table_name}"
    stage_fqn = f"{REDSHIFT_SCHEMA}.stg_{table_name}"
    col_list = ", ".join(df.columns)

    # The rows of earlier runs that the source no longer has
    in_scope = "is_active" if table_name in KEPT_AS_INACTIVE else f"NOT ({APP_ROWS.get(table_name, 'FALSE')})"
    gone = f"{in_scope} AND {merge_key} NOT IN (SELECT {merge_key} FROM {stage_fqn})"
    remove_gone = f"UPDATE {target_fqn} SET is_active = FALSE" if table_name in KEPT_AS_INACTIVE else f"DELETE FROM {target_fqn}"
    # Redshift may hold rows that S3 never had, so it checks the limit too. Turning the text into a number fails and undoes everything
    check_limit = "" if allow_large_delete else f"""
    SELECT CAST(CASE WHEN gone * 100 > total * {MAX_DELETE_PCT} THEN 'REFUSED: too many rows of {table_name} would go' ELSE '0' END AS INTEGER)
    FROM (SELECT COUNT(*) AS gone FROM {target_fqn} WHERE {gone}) g
    CROSS JOIN (SELECT COUNT(*) AS total FROM {target_fqn} WHERE {in_scope}) t;
    """

    upsert_sql = f"""
    BEGIN;
    {check_limit}
    {remove_gone} WHERE {gone};

    DELETE FROM {target_fqn}
    WHERE {merge_key} IN (SELECT {merge_key} FROM {stage_fqn});

    INSERT INTO {target_fqn} ({col_list})
    SELECT {col_list} FROM {stage_fqn};

    DROP TABLE IF EXISTS {stage_fqn};
    COMMIT;
    """

    dyf = DynamicFrame.fromDF(df, glueContext, f"rs_{table_name}")
    glueContext.write_dynamic_frame.from_options(
        frame=dyf,
        connection_type="redshift",
        connection_options={
            "useConnectionProperties": "true",
            "connectionName": redshift_conn,
            "dbtable": stage_fqn,
            "redshiftTmpDir": f"{REDSHIFT_TEMP_DIR}{table_name}/",
            "preactions": f"DROP TABLE IF EXISTS {stage_fqn}; CREATE TABLE {stage_fqn} (LIKE {target_fqn});",
            "postactions": upsert_sql,
        },
        transformation_ctx=f"write_rs_{table_name}",
    )


def publish_gold(df: DataFrame, table_name: str, merge_key: str, partition_cols: list = None):
    partition_cols = partition_cols or []
    out_path = f"{gold_root}/{table_name}/"
    if partition_cols:
        df = df.repartition(*partition_cols)  # one file per date instead of one per Spark task
    writer = df.write.mode("overwrite").format("parquet").option("compression", "snappy")
    if partition_cols and not df.isEmpty():  # an empty table split by date has no files at all, so nobody could read it
        writer = writer.partitionBy(*partition_cols)
    writer.save(out_path)
    sync_gold_catalog(df, table_name, out_path, partition_cols)
    upsert_to_redshift(df, table_name, merge_key)
    print(f"Published {table_name} -> {out_path}")


# ==============================================================================
# DIMENSIONS
# ==============================================================================
def build_gold_dim_date() -> DataFrame:
    df = spark.sql(
        f"""
        SELECT explode(
            sequence(to_date('{DATE_START}'), to_date('{DATE_END}'), interval 1 day)
        ) AS full_date
        """
    )
    out = df.select(
        F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_sk"),
        F.col("full_date").cast("date"),
        F.year("full_date").cast("int").alias("year"),
        F.quarter("full_date").cast("int").alias("quarter"),
        F.month("full_date").cast("int").alias("month"),
        F.date_format("full_date", "MMMM").cast("string").alias("month_name"),
        F.dayofmonth("full_date").cast("int").alias("day"),
        F.dayofweek("full_date").cast("int").alias("day_of_week"),
        F.date_format("full_date", "EEEE").cast("string").alias("weekday_name"),
        F.weekofyear("full_date").cast("int").alias("week_of_year"),
        F.date_format("full_date", "yyyy-MM").cast("string").alias("year_month"),
        F.dayofweek("full_date").isin([1, 7]).cast("boolean").alias("is_weekend"),
    )
    return out


def build_gold_dim_suppliers() -> DataFrame:
    src = read_silver_table("suppliers")

    out = src.select(
        sk_expr(F.col("supplier_id")).alias("supplier_sk"),
        F.col("supplier_id").cast("string"),
        F.col("supplier_name").cast("string"),
        F.col("country").cast("string"),
        F.col("lead_time_days").cast("int"),
        F.col("payment_terms").cast("string"),
        F.col("is_active").cast("boolean"),
    )
    return out


def build_gold_dim_customers() -> DataFrame:
    src = read_silver_table("customers")

    real_df = src.select(
        sk_expr(F.col("customer_id")).alias("customer_sk"),
        F.col("customer_id").cast("string"),
        F.regexp_extract(F.col("email"), r"^([^@]+)", 1).cast("string").alias("customer_name"),
        F.col("city").cast("string"),
        F.col("country").cast("string"),
        F.col("customer_segment").cast("string"),
        F.col("loyalty_tier").cast("string"),
        F.col("signup_date").cast("date"),
        F.col("is_active").cast("boolean"),
    )
    guest_df = spark.createDataFrame(
        [(-1, "GUEST", "Guest Customer", "UNKNOWN", "UNKNOWN", "GUEST", "NONE", None, False)],
        schema=real_df.schema,
    )
    out = real_df.unionByName(guest_df)
    return out


def build_gold_dim_stores() -> DataFrame:
    src = read_silver_table("stores")

    out = src.select(
        sk_expr(F.col("store_id")).alias("store_sk"),
        F.col("store_id").cast("string"),
        F.col("store_name").cast("string"),
        F.col("city").cast("string"),
        F.col("country").cast("string"),
        F.col("store_type").cast("string"),
        F.col("opened_date").cast("date"),
        F.col("timezone").cast("string"),
        F.col("is_active").cast("boolean"),
    )
    return out


def build_gold_dim_promotions() -> DataFrame:
    src = read_silver_table("promotions")

    real_df = src.select(
        sk_expr(F.col("promotion_id")).alias("promotion_sk"),
        F.col("promotion_id").cast("string"),
        F.col("promotion_name").cast("string"),
        F.col("promotion_type").cast("string"),
        F.col("discount_value").cast("decimal(12,2)"),
        F.col("start_date").cast("date"),
        F.col("end_date").cast("date"),
        F.col("channel").cast("string"),
        F.col("status").cast("string"),
    )
    no_promo_df = spark.createDataFrame(
        [(0, "NO_PROMO", "No Promotion", "NONE", None, None, None, "ALL", "NOT_APPLICABLE")],
        schema=real_df.schema,
    )
    out = real_df.unionByName(no_promo_df)
    return out


def build_gold_dim_products() -> DataFrame:
    prod = read_silver_table("products")
    sup_sk = read_gold_table("gold_dim_suppliers").select("supplier_id", "supplier_sk")

    joined = prod.join(F.broadcast(sup_sk), on="supplier_id", how="left")
    out = joined.select(
        sk_expr(F.col("product_id")).alias("product_sk"),
        F.col("product_id").cast("string"),
        F.col("sku").cast("string"),
        F.col("product_name").cast("string"),
        F.col("category").cast("string"),
        F.col("brand").cast("string"),
        F.col("supplier_sk").cast("long"),
        F.col("supplier_id").cast("string"),
        F.col("unit_cost").cast("decimal(12,2)"),
        F.col("list_price").cast("decimal(12,2)"),
        F.col("unit_margin").cast("decimal(12,2)"),
        F.col("margin_pct").cast("decimal(5,2)"),
        F.col("tax_rate").cast("decimal(5,4)"),
        F.col("unit").cast("string"),
        F.col("currency").cast("string"),
        F.col("is_active").cast("boolean"),
        F.col("created_at").cast("timestamp"),
    )
    return out


# ==============================================================================
# FACTS
# ==============================================================================
def build_gold_fact_orders() -> DataFrame:
    orders = read_silver_table("orders")
    cust_sk = read_gold_table("gold_dim_customers").select("customer_id", "customer_sk")
    store_sk = read_gold_table("gold_dim_stores").select("store_id", "store_sk")
    promo_sk = read_gold_table("gold_dim_promotions").select("promotion_id", "promotion_sk")

    df = (
        orders.join(F.broadcast(cust_sk), on="customer_id", how="left")
        .join(F.broadcast(store_sk), on="store_id", how="left")
        .join(F.broadcast(promo_sk), on="promotion_id", how="left")
    )

    out = df.select(
        F.col("order_id").cast("string"),
        F.date_format(F.col("order_date"), "yyyyMMdd").cast("int").alias("order_date_sk"),
        guest_or_customer_sk(F.col("is_guest_checkout")).alias("customer_sk"),
        F.col("store_sk").cast("long"),
        F.when(F.col("promotion_id").isNull(), F.lit(0)).otherwise(F.col("promotion_sk")).cast("long").alias("promotion_sk"),
        F.col("customer_id").cast("string"),
        F.col("store_id").cast("string"),
        F.col("promotion_id").cast("string"),
        F.col("order_timestamp").cast("timestamp"),
        F.col("order_status").cast("string"),
        F.col("channel").cast("string"),
        F.col("currency").cast("string"),
        F.col("subtotal").cast("decimal(12,2)"),
        F.col("tax_amount").cast("decimal(12,2)"),
        F.col("shipping_amount").cast("decimal(12,2)"),
        F.col("billed_total_amount").cast("decimal(12,2)").alias("total_amount"),
        F.col("recalculated_total_with_shipping").cast("decimal(12,2)"),
        F.col("has_shipping_variance").cast("boolean"),
        F.col("is_guest_checkout").cast("boolean"),
        F.col("order_date").cast("date"),
    )
    return out


def build_gold_fact_sales() -> DataFrame:
    lines = read_silver_table("order_lines")
    orders = read_silver_table("orders").select("order_id", "customer_id", "store_id", "order_date", "is_guest_checkout")
    cust_sk = read_gold_table("gold_dim_customers").select("customer_id", "customer_sk")
    prod_sk = read_gold_table("gold_dim_products").select("product_id", "product_sk")
    store_sk = read_gold_table("gold_dim_stores").select("store_id", "store_sk")
    promo_sk = read_gold_table("gold_dim_promotions").select("promotion_id", "promotion_sk")

    df = (
        lines.join(orders, on="order_id", how="left")
        .withColumn("effective_order_date", F.coalesce(lines["order_date"], orders["order_date"]))
        .withColumn("effective_promo_id", F.coalesce(lines["promotion_id"], F.lit("NO_PROMO")))
        .join(F.broadcast(cust_sk), on="customer_id", how="left")
        .join(F.broadcast(prod_sk), on="product_id", how="left")
        .join(F.broadcast(store_sk), on="store_id", how="left")
        .join(F.broadcast(promo_sk), promo_sk["promotion_id"] == F.col("effective_promo_id"), how="left")
    )

    out = df.select(
        F.col("order_line_id").cast("string"),
        F.col("order_id").cast("string"),
        F.date_format(F.col("effective_order_date"), "yyyyMMdd").cast("int").alias("date_sk"),
        guest_or_customer_sk(F.col("is_guest_checkout")).alias("customer_sk"),
        F.col("product_sk").cast("long"),
        F.col("store_sk").cast("long"),
        F.col("promotion_sk").cast("long"),
        F.col("quantity").cast("int"),
        F.col("unit_price").cast("decimal(12,2)"),
        F.col("discount_amount").cast("decimal(12,2)"),
        F.col("line_amount").cast("decimal(12,2)"),
        F.col("effective_order_date").cast("date").alias("order_date"),
    )
    return out


def build_gold_fact_payments() -> DataFrame:
    pay = read_silver_table("payments")
    orders = read_silver_table("orders").select("order_id", "customer_id", "store_id", "is_guest_checkout")
    cust_sk = read_gold_table("gold_dim_customers").select("customer_id", "customer_sk")
    store_sk = read_gold_table("gold_dim_stores").select("store_id", "store_sk")

    df = (
        pay.join(orders, on="order_id", how="left")
        .join(F.broadcast(cust_sk), on="customer_id", how="left")
        .join(F.broadcast(store_sk), on="store_id", how="left")
    )
    out = df.select(
        F.col("payment_id").cast("string"),
        F.col("order_id").cast("string"),
        F.date_format(F.col("payment_date"), "yyyyMMdd").cast("int").alias("date_sk"),
        guest_or_customer_sk(F.col("is_guest_checkout")).alias("customer_sk"),
        F.col("store_sk").cast("long"),
        F.col("payment_method").cast("string"),
        F.col("payment_status").cast("string"),
        F.col("provider").cast("string"),
        F.col("payment_amount").cast("decimal(12,2)"),
        F.col("payment_timestamp").cast("timestamp"),
        F.col("payment_date").cast("date"),
    )
    return out


def build_gold_fact_returns() -> DataFrame:
    ret = read_silver_table("returns")
    orders = read_silver_table("orders").select("order_id", "store_id")
    # The source does not say which product came back, so only single-product orders can name one
    lines = (
        read_silver_table("order_lines")
        .groupBy("order_id")
        .agg(F.min("product_id").alias("product_id"), F.countDistinct("product_id").alias("_products"))
        .filter(F.col("_products") == 1)
        .drop("_products")
    )
    cust_sk = read_gold_table("gold_dim_customers").select("customer_id", "customer_sk")
    prod_sk = read_gold_table("gold_dim_products").select("product_id", "product_sk")
    store_sk = read_gold_table("gold_dim_stores").select("store_id", "store_sk")

    df = (
        ret.join(orders, on="order_id", how="left")
        .join(lines, on="order_id", how="left")
        .join(F.broadcast(cust_sk), on="customer_id", how="left")
        .join(F.broadcast(prod_sk), on="product_id", how="left")
        .join(F.broadcast(store_sk), on="store_id", how="left")
    )
    out = df.select(
        F.col("return_id").cast("string"),
        F.col("order_id").cast("string"),
        F.date_format(F.col("return_date"), "yyyyMMdd").cast("int").alias("date_sk"),
        guest_or_customer_sk(F.col("customer_id").isNull()).alias("customer_sk"),
        F.col("product_sk").cast("long"),
        F.col("store_sk").cast("long"),
        F.col("return_status").cast("string"),
        F.col("reason").cast("string"),
        F.col("refund_amount").cast("decimal(12,2)"),
        F.col("return_timestamp").cast("timestamp"),
        F.col("return_date").cast("date"),
    )
    return out


def build_gold_fact_inventory() -> DataFrame:
    inv = read_silver_table("inventory_snapshots")
    prod_sk = read_gold_table("gold_dim_products").select("product_id", "product_sk")
    store_sk = read_gold_table("gold_dim_stores").select("store_id", "store_sk")

    df = (
        inv.join(F.broadcast(prod_sk), on="product_id", how="left")
        .join(F.broadcast(store_sk), on="store_id", how="left")
    )
    out = df.select(
        F.col("snapshot_id").cast("string"),
        F.date_format(F.col("snapshot_date"), "yyyyMMdd").cast("int").alias("date_sk"),
        F.col("product_sk").cast("long"),
        F.col("store_sk").cast("long"),
        F.col("snapshot_timestamp").cast("timestamp"),
        F.col("on_hand_qty").cast("int"),
        F.col("reserved_qty").cast("int"),
        F.col("available_qty").cast("int").alias("stock_quantity"),
        F.col("reorder_point").cast("int"),
        F.col("has_negative_available").cast("boolean"),
        F.col("is_low_stock").cast("boolean"),
        F.col("snapshot_date").cast("date"),
    )
    return out


def build_gold_fact_competitor() -> DataFrame:
    comp = read_silver_table("competitor_prices")
    prod_sk = read_gold_table("gold_dim_products").select("product_id", "product_sk")
    store_sk = read_gold_table("gold_dim_stores").select("store_id", "store_sk")

    df = (
        comp.join(F.broadcast(prod_sk), on="product_id", how="left")
        .join(F.broadcast(store_sk), on="store_id", how="left")
    )
    out = df.select(
        F.col("observation_id").cast("string"),
        F.date_format(F.col("observation_date"), "yyyyMMdd").cast("int").alias("date_sk"),
        F.col("product_sk").cast("long"),
        F.col("store_sk").cast("long"),
        F.col("competitor_id").cast("string"),
        F.col("competitor_name").cast("string"),
        F.col("availability").cast("string"),
        F.col("source").cast("string"),
        F.col("competitor_price").cast("decimal(12,2)"),
        F.col("observed_at").cast("timestamp"),
        F.col("observation_date").cast("date"),
    )
    return out


def build_gold_fact_price_changes() -> DataFrame:
    pc = read_silver_table("price_changes")
    prod_sk = read_gold_table("gold_dim_products").select("product_id", "product_sk")
    store_sk = read_gold_table("gold_dim_stores").select("store_id", "store_sk")

    df = (
        pc.join(F.broadcast(prod_sk), on="product_id", how="left")
        .join(F.broadcast(store_sk), on="store_id", how="left")
    )
    out = df.select(
        F.col("price_change_id").cast("string"),
        F.date_format(F.col("effective_date"), "yyyyMMdd").cast("int").alias("date_sk"),
        F.col("product_sk").cast("long"),
        F.col("store_sk").cast("long"),
        F.col("reason").cast("string"),
        F.col("old_price").cast("decimal(12,2)"),
        F.col("new_price").cast("decimal(12,2)"),
        F.col("price_delta").cast("decimal(12,2)"),
        F.col("effective_timestamp").cast("timestamp"),
        F.col("effective_date").cast("date"),
    )
    return out


# ==============================================================================
# MAIN RUNNER
# ==============================================================================
# {table: (builder, key, partition columns)}
GOLD_TABLES = {
    "gold_dim_date": (build_gold_dim_date, "date_sk", None),
    "gold_dim_suppliers": (build_gold_dim_suppliers, "supplier_sk", None),
    "gold_dim_customers": (build_gold_dim_customers, "customer_sk", None),
    "gold_dim_stores": (build_gold_dim_stores, "store_sk", None),
    "gold_dim_promotions": (build_gold_dim_promotions, "promotion_sk", None),
    "gold_dim_products": (build_gold_dim_products, "product_sk", None),
    "gold_fact_orders": (build_gold_fact_orders, "order_id", ["order_date"]),
    "gold_fact_sales": (build_gold_fact_sales, "order_line_id", ["order_date"]),
    "gold_fact_payments": (build_gold_fact_payments, "payment_id", ["payment_date"]),
    "gold_fact_returns": (build_gold_fact_returns, "return_id", ["return_date"]),
    "gold_fact_inventory": (build_gold_fact_inventory, "snapshot_id", ["snapshot_date"]),
    "gold_fact_competitor": (build_gold_fact_competitor, "observation_id", ["observation_date"]),
    "gold_fact_price_changes": (build_gold_fact_price_changes, "price_change_id", ["effective_date"]),
}


# {Gold table: (Silver table, rows that the job adds, {Gold column: Silver column} whose totals must match)}
SILVER_SOURCES = {
    "gold_dim_suppliers": ("suppliers", 0, {}),
    "gold_dim_customers": ("customers", 1, {}),  # GUEST
    "gold_dim_stores": ("stores", 0, {}),
    "gold_dim_promotions": ("promotions", 1, {}),  # NO_PROMO
    "gold_dim_products": ("products", 0, {"list_price": "list_price"}),
    "gold_fact_orders": ("orders", 0, {"total_amount": "billed_total_amount"}),
    "gold_fact_sales": ("order_lines", 0, {"line_amount": "line_amount", "quantity": "quantity"}),
    "gold_fact_payments": ("payments", 0, {"payment_amount": "payment_amount"}),
    "gold_fact_returns": ("returns", 0, {"refund_amount": "refund_amount"}),
    "gold_fact_inventory": ("inventory_snapshots", 0, {"on_hand_qty": "on_hand_qty"}),
    "gold_fact_competitor": ("competitor_prices", 0, {"competitor_price": "competitor_price"}),
    "gold_fact_price_changes": ("price_changes", 0, {"new_price": "new_price"}),
}


def resolve_tables(selection: str) -> list:
    """The chosen tables, dimensions first, because the facts look up their keys."""
    groups = {"all": DIM_ORDER + FACT_ORDER, "dims": DIM_ORDER, "facts": FACT_ORDER}
    if selection in groups:
        return groups[selection]
    names = [x.strip() for x in selection.split(",") if x.strip()]
    unknown = [t for t in names if t not in groups["all"]]
    if unknown or not names:
        raise ValueError(f"--tables has unknown names {unknown}. Use 'all', 'dims', 'facts' or names from {groups['all']}")
    return [t for t in groups["all"] if t in names]


def check_keys(table_name: str, key: str) -> list:
    rows, with_key, keys = built[table_name].agg(F.count("*"), F.count(key), F.count_distinct(key)).first()
    print(f"[{table_name}] {rows} rows")
    return [f"{table_name}: {rows - with_key} rows without {key}, {with_key - keys} duplicates"] if rows != keys else []


def check_against_silver(table_name: str) -> list:
    if table_name not in SILVER_SOURCES:
        return []
    silver_name, added, columns = SILVER_SOURCES[table_name]
    in_gold = built[table_name].agg(F.count("*"), *[F.sum(c) for c in columns]).first()
    in_silver = read_silver_table(silver_name).agg(F.count("*") + added, *[F.sum(c) for c in columns.values()]).first()
    return [
        f"{table_name}: {what} is {gold}, but Silver has {silver}"
        for what, gold, silver in zip(["rows", *columns], in_gold, in_silver)
        if gold != silver
    ]


def check_unknown_ids(table_name: str, key: str) -> list:
    # A return of an order with several products has no product, because the source does not say which one came back
    keys = [c for c in built[table_name].columns if c.endswith("_sk") and c != key and (table_name, c) != ("gold_fact_returns", "product_sk")]
    if not keys:
        return []
    rows, *unknown = built[table_name].agg(F.count("*"), *[F.count_if(F.col(c).isNull()) for c in keys]).first()
    limit = max_unknown_pct if table_name.startswith("gold_fact_") else max_unknown_pct_reference
    problems = []
    for column, count in zip(keys, unknown):
        text = f"{table_name}: {count} of {rows} rows have an unknown {column.removesuffix('_sk')}, the limit is {limit}%"
        if count:
            print(text)
        if count * 100 > limit * rows:
            problems.append(text)
    return problems


def read_last_run(table_name: str):
    try:
        return spark.read.parquet(f"{gold_root}/{table_name}/")
    except AnalysisException as error:
        if "PATH_NOT_FOUND" in str(error) or "UNABLE_TO_INFER_SCHEMA" in str(error):
            return None  # the first run, or an empty folder
        raise


def check_gone_rows(table_name: str, key: str) -> list:
    """Compares with the last run, and adds the products and stores that are gone as inactive rows."""
    df, last = built[table_name], read_last_run(table_name)
    if not allow_large_delete and df.isEmpty():
        return [f"{table_name}: no rows to load. If that is right, run once with --allow_large_delete true"]
    if last is None:
        return []
    if table_name in KEPT_AS_INACTIVE:
        # Collected, because the write replaces the files they come from
        old = [r.asDict() for r in last.join(df, key, "left_anti").select(df.columns).collect()]
        if old:
            built[table_name] = df.unionByName(spark.createDataFrame([{**r, "is_active": False} for r in old], df.schema))
        gone, total, what = sum(1 for r in old if r["is_active"]), last.filter("is_active").count(), "become inactive"
    else:
        gone, total, what = last.join(df, key, "left_anti").count(), last.count(), "be deleted"
    if gone:
        print(f"[{table_name}] {gone} of {total} rows are gone from the source")
    too_many = gone * 100 > total * MAX_DELETE_PCT and not allow_large_delete
    return [f"{table_name}: {gone} of {total} rows would {what}, the limit is {MAX_DELETE_PCT}%. If that is right, run once with --allow_large_delete true"] if too_many else []


def run_tables(tables: list):
    """Builds and checks every table first, and only then writes, so bad data changes nothing."""
    built.clear()
    problems = []
    for t in tables:
        build, key, _ = GOLD_TABLES[t]
        built[t] = build().persist()  # kept, so the checks, S3 and Redshift do not each compute it again
        problems += check_keys(t, key) + check_against_silver(t) + check_unknown_ids(t, key)
        problems += check_gone_rows(t, key)  # last, because it can add rows that are not in Silver
    if problems:
        raise ValueError(f"Nothing was written to Gold. {'; '.join(problems)}")

    for t in tables:
        _, key, partition_cols = GOLD_TABLES[t]
        publish_gold(built[t], t, key, partition_cols)


# Glue runs this file as __main__; the tests import it, which starts nothing
if __name__ == "__main__":
    raw_args = getResolvedOptions(sys.argv, ["JOB_NAME"])
    extra_args = {}
    for flag in [
        "--silver_db",
        "--gold_db",
        "--silver_bucket",
        "--gold_bucket",
        "--tables",
        "--write_redshift",
        "--redshift_conn",
        "--allow_large_delete",
        "--max_unknown_pct",
        "--max_unknown_pct_reference",
    ]:
        if flag in sys.argv:
            i = sys.argv.index(flag)
            if i + 1 < len(sys.argv):
                extra_args[flag.lstrip("-")] = sys.argv[i + 1]

    silver_db = extra_args.get("silver_db", SILVER_DB)
    gold_db = extra_args.get("gold_db", GOLD_DB)
    silver_bucket = extra_args.get("silver_bucket", SILVER_BUCKET)
    gold_bucket = extra_args.get("gold_bucket", GOLD_BUCKET)
    tables_arg = extra_args.get("tables", "all").strip().lower()
    write_redshift = extra_args.get("write_redshift", "true").strip().lower() == "true"
    redshift_conn = extra_args.get("redshift_conn", REDSHIFT_CONN_NAME)
    allow_large_delete = extra_args.get("allow_large_delete", "false").strip().lower() == "true"
    max_unknown_pct = float(extra_args.get("max_unknown_pct", max_unknown_pct))
    max_unknown_pct_reference = float(extra_args.get("max_unknown_pct_reference", max_unknown_pct_reference))

    sc = SparkContext.getOrCreate()
    glueContext = GlueContext(sc)
    spark = glueContext.spark_session
    job = Job(glueContext)
    job.init(raw_args["JOB_NAME"], raw_args)

    configure_spark(spark)

    silver_root = f"s3://{silver_bucket}/pricepulse/silver"
    gold_root = f"s3://{gold_bucket}/pricepulse/gold"
    glue_client = boto3.client("glue", region_name=REGION)
    run_tables(resolve_tables(tables_arg))
    print("Silver -> Gold Galaxy Schema pipeline completed.")
    job.commit()
