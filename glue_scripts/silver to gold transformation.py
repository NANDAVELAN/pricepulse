import sys
import boto3
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from pyspark.context import SparkContext
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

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

def configure_spark(spark):
    # Every run rebuilds whole tables, so replace all date folders; "dynamic" would leave stale copies behind
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "static")
    spark.conf.set("spark.sql.session.timeZone", "UTC")


def sk_expr(col_expr):
    """Deterministic non-negative BIGINT surrogate key across reruns."""
    return F.pmod(F.xxhash64(F.trim(col_expr)), F.lit(MAX_SK_MOD)).cast("long")


def assert_unique(df: DataFrame, key_cols: list, label: str):
    dups = df.groupBy(*key_cols).count().filter(F.col("count") > 1)
    if dups.limit(1).count() > 0:
        raise ValueError(f"Duplicate key detected in {label} on {key_cols}")


def assert_no_null_pk(df: DataFrame, pk_col: str, label: str):
    nulls = df.filter(F.col(pk_col).isNull())
    if nulls.limit(1).count() > 0:
        raise ValueError(f"Null PK detected in {label} on {pk_col}")


def read_silver_table(name: str) -> DataFrame:
    return spark.read.parquet(f"{silver_root}/{name}/")


def read_gold_table(name: str) -> DataFrame:
    return spark.read.parquet(f"{gold_root}/{name}/")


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

    upsert_sql = f"""
    BEGIN;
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
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.save(out_path)
    sync_gold_catalog(df, table_name, out_path, partition_cols)
    upsert_to_redshift(df, table_name, merge_key)
    print(f"Published {table_name} -> {out_path} (rows={df.count()})")


# ==============================================================================
# DIMENSIONS
# ==============================================================================
def build_gold_dim_date():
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
    assert_no_null_pk(out, "date_sk", "gold_dim_date")
    assert_unique(out, ["date_sk"], "gold_dim_date")
    publish_gold(out, "gold_dim_date", "date_sk")


def build_gold_dim_suppliers():
    src = read_silver_table("suppliers")
    assert_no_null_pk(src, "supplier_id", "suppliers")
    assert_unique(src, ["supplier_id"], "suppliers")

    out = src.select(
        sk_expr(F.col("supplier_id")).alias("supplier_sk"),
        F.col("supplier_id").cast("string"),
        F.col("supplier_name").cast("string"),
        F.col("country").cast("string"),
        F.col("lead_time_days").cast("int"),
        F.col("payment_terms").cast("string"),
        F.col("is_active").cast("boolean"),
    )
    assert_unique(out, ["supplier_sk"], "gold_dim_suppliers")
    publish_gold(out, "gold_dim_suppliers", "supplier_sk")


def build_gold_dim_customers():
    src = read_silver_table("customers")
    assert_no_null_pk(src, "customer_id", "customers")
    assert_unique(src, ["customer_id"], "customers")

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
    assert_unique(out, ["customer_sk"], "gold_dim_customers")
    publish_gold(out, "gold_dim_customers", "customer_sk")


def build_gold_dim_stores():
    src = read_silver_table("stores")
    assert_no_null_pk(src, "store_id", "stores")
    assert_unique(src, ["store_id"], "stores")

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
    assert_unique(out, ["store_sk"], "gold_dim_stores")
    publish_gold(out, "gold_dim_stores", "store_sk")


def build_gold_dim_promotions():
    src = read_silver_table("promotions")
    assert_no_null_pk(src, "promotion_id", "promotions")
    assert_unique(src, ["promotion_id"], "promotions")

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
    assert_unique(out, ["promotion_sk"], "gold_dim_promotions")
    publish_gold(out, "gold_dim_promotions", "promotion_sk")


def build_gold_dim_products():
    prod = read_silver_table("products")
    sup_sk = read_gold_table("gold_dim_suppliers").select("supplier_id", "supplier_sk")
    assert_no_null_pk(prod, "product_id", "products")
    assert_unique(prod, ["product_id"], "products")

    joined = prod.join(F.broadcast(sup_sk), on="supplier_id", how="left")
    out = joined.select(
        sk_expr(F.col("product_id")).alias("product_sk"),
        F.col("product_id").cast("string"),
        F.col("sku").cast("string"),
        F.col("product_name").cast("string"),
        F.col("category").cast("string"),
        F.col("brand").cast("string"),
        F.coalesce(F.col("supplier_sk"), F.lit(-1).cast("long")).alias("supplier_sk"),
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
    assert_unique(out, ["product_sk"], "gold_dim_products")
    publish_gold(out, "gold_dim_products", "product_sk")


# ==============================================================================
# FACTS
# ==============================================================================
def build_gold_fact_orders():
    orders = read_silver_table("orders")
    cust_sk = read_gold_table("gold_dim_customers").select("customer_id", "customer_sk")
    store_sk = read_gold_table("gold_dim_stores").select("store_id", "store_sk")
    promo_sk = read_gold_table("gold_dim_promotions").select("promotion_id", "promotion_sk")

    assert_no_null_pk(orders, "order_id", "orders")
    assert_unique(orders, ["order_id"], "orders")

    df = (
        orders.join(F.broadcast(cust_sk), on="customer_id", how="left")
        .join(F.broadcast(store_sk), on="store_id", how="left")
        .join(F.broadcast(promo_sk), on="promotion_id", how="left")
    )

    out = df.select(
        F.col("order_id").cast("string"),
        F.date_format(F.col("order_date"), "yyyyMMdd").cast("int").alias("order_date_sk"),
        F.coalesce(F.col("customer_sk"), F.lit(-1).cast("long")).alias("customer_sk"),
        F.col("store_sk").cast("long"),
        F.coalesce(F.col("promotion_sk"), F.lit(0).cast("long")).alias("promotion_sk"),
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
    assert_unique(out, ["order_id"], "gold_fact_orders")
    publish_gold(out, "gold_fact_orders", "order_id", ["order_date"])


def build_gold_fact_sales():
    lines = read_silver_table("order_lines")
    orders = read_silver_table("orders").select("order_id", "customer_id", "store_id", "order_date")
    cust_sk = read_gold_table("gold_dim_customers").select("customer_id", "customer_sk")
    prod_sk = read_gold_table("gold_dim_products").select("product_id", "product_sk")
    store_sk = read_gold_table("gold_dim_stores").select("store_id", "store_sk")
    promo_sk = read_gold_table("gold_dim_promotions").select("promotion_id", "promotion_sk")

    assert_no_null_pk(lines, "order_line_id", "order_lines")
    assert_unique(lines, ["order_line_id"], "order_lines")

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
        F.coalesce(F.col("customer_sk"), F.lit(-1).cast("long")).alias("customer_sk"),
        F.col("product_sk").cast("long"),
        F.col("store_sk").cast("long"),
        F.coalesce(F.col("promotion_sk"), F.lit(0).cast("long")).alias("promotion_sk"),
        F.col("quantity").cast("int"),
        F.col("unit_price").cast("decimal(12,2)"),
        F.col("discount_amount").cast("decimal(12,2)"),
        F.col("line_amount").cast("decimal(12,2)"),
        F.col("effective_order_date").cast("date").alias("order_date"),
    )
    assert_unique(out, ["order_line_id"], "gold_fact_sales")
    publish_gold(out, "gold_fact_sales", "order_line_id", ["order_date"])


def build_gold_fact_payments():
    pay = read_silver_table("payments")
    orders = read_silver_table("orders").select("order_id", "customer_id", "store_id")
    cust_sk = read_gold_table("gold_dim_customers").select("customer_id", "customer_sk")
    store_sk = read_gold_table("gold_dim_stores").select("store_id", "store_sk")

    assert_no_null_pk(pay, "payment_id", "payments")
    assert_unique(pay, ["payment_id"], "payments")

    df = (
        pay.join(orders, on="order_id", how="left")
        .join(F.broadcast(cust_sk), on="customer_id", how="left")
        .join(F.broadcast(store_sk), on="store_id", how="left")
    )
    out = df.select(
        F.col("payment_id").cast("string"),
        F.col("order_id").cast("string"),
        F.date_format(F.col("payment_date"), "yyyyMMdd").cast("int").alias("date_sk"),
        F.coalesce(F.col("customer_sk"), F.lit(-1).cast("long")).alias("customer_sk"),
        F.col("store_sk").cast("long"),
        F.col("payment_method").cast("string"),
        F.col("payment_status").cast("string"),
        F.col("provider").cast("string"),
        F.col("payment_amount").cast("decimal(12,2)"),
        F.col("payment_timestamp").cast("timestamp"),
        F.col("payment_date").cast("date"),
    )
    assert_unique(out, ["payment_id"], "gold_fact_payments")
    publish_gold(out, "gold_fact_payments", "payment_id", ["payment_date"])


def build_gold_fact_returns():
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

    assert_no_null_pk(ret, "return_id", "returns")
    assert_unique(ret, ["return_id"], "returns")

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
        F.coalesce(F.col("customer_sk"), F.lit(-1).cast("long")).alias("customer_sk"),
        F.col("product_sk").cast("long"),
        F.col("store_sk").cast("long"),
        F.col("return_status").cast("string"),
        F.col("reason").cast("string"),
        F.col("refund_amount").cast("decimal(12,2)"),
        F.col("return_timestamp").cast("timestamp"),
        F.col("return_date").cast("date"),
    )
    assert_unique(out, ["return_id"], "gold_fact_returns")
    publish_gold(out, "gold_fact_returns", "return_id", ["return_date"])


def build_gold_fact_inventory():
    inv = read_silver_table("inventory_snapshots")
    prod_sk = read_gold_table("gold_dim_products").select("product_id", "product_sk")
    store_sk = read_gold_table("gold_dim_stores").select("store_id", "store_sk")

    assert_no_null_pk(inv, "snapshot_id", "inventory_snapshots")
    assert_unique(inv, ["snapshot_id"], "inventory_snapshots")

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
    assert_unique(out, ["snapshot_id"], "gold_fact_inventory")
    publish_gold(out, "gold_fact_inventory", "snapshot_id", ["snapshot_date"])


def build_gold_fact_competitor():
    comp = read_silver_table("competitor_prices")
    prod_sk = read_gold_table("gold_dim_products").select("product_id", "product_sk")
    store_sk = read_gold_table("gold_dim_stores").select("store_id", "store_sk")

    assert_no_null_pk(comp, "observation_id", "competitor_prices")
    assert_unique(comp, ["observation_id"], "competitor_prices")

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
    assert_unique(out, ["observation_id"], "gold_fact_competitor")
    publish_gold(out, "gold_fact_competitor", "observation_id", ["observation_date"])


def build_gold_fact_price_changes():
    pc = read_silver_table("price_changes")
    prod_sk = read_gold_table("gold_dim_products").select("product_id", "product_sk")
    store_sk = read_gold_table("gold_dim_stores").select("store_id", "store_sk")

    assert_no_null_pk(pc, "price_change_id", "price_changes")
    assert_unique(pc, ["price_change_id"], "price_changes")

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
    assert_unique(out, ["price_change_id"], "gold_fact_price_changes")
    publish_gold(out, "gold_fact_price_changes", "price_change_id", ["effective_date"])


# ==============================================================================
# MAIN RUNNER
# ==============================================================================
DIM_FUNCS = {
    "gold_dim_date": build_gold_dim_date,
    "gold_dim_suppliers": build_gold_dim_suppliers,
    "gold_dim_customers": build_gold_dim_customers,
    "gold_dim_stores": build_gold_dim_stores,
    "gold_dim_promotions": build_gold_dim_promotions,
    "gold_dim_products": build_gold_dim_products,
}

FACT_FUNCS = {
    "gold_fact_orders": build_gold_fact_orders,
    "gold_fact_sales": build_gold_fact_sales,
    "gold_fact_payments": build_gold_fact_payments,
    "gold_fact_returns": build_gold_fact_returns,
    "gold_fact_inventory": build_gold_fact_inventory,
    "gold_fact_competitor": build_gold_fact_competitor,
    "gold_fact_price_changes": build_gold_fact_price_changes,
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


def run_tables(tables: list):
    for t in tables:
        {**DIM_FUNCS, **FACT_FUNCS}[t]()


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
