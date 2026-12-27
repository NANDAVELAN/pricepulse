import sys
import boto3
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

# ==============================================================================
# CONFIGURATION
# ==============================================================================
REGION = "us-east-1"
BRONZE_BUCKET = "nandy-pricepulse-bronze"
SILVER_BUCKET = "nandy-pricepulse-silver"
SILVER_DB = "pricepulse_silver"
DEFAULT_TZ = "Asia/Kolkata"

ALL_TABLES = [
    "stores",
    "suppliers",
    "products",
    "customers",
    "promotions",
    "orders",
    "order_lines",
    "payments",
    "returns",
    "inventory_snapshots",
    "competitor_prices",
    "price_changes",
]

def configure_spark(spark):
    # Every run rebuilds whole tables, so replace all date folders; "dynamic" would leave stale copies behind
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "static")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    # Otherwise Spark reads only the columns a query needs, and a count does not notice rows with too few columns
    spark.conf.set("spark.sql.csv.parser.columnPruning.enabled", "false")


def resolve_tables(selection: str) -> list:
    if not selection or selection.lower() == "all":
        return ALL_TABLES
    return [t.strip() for t in selection.split(",") if t.strip() in ALL_TABLES]


def find_bronze_s3_uri(table_name: str) -> str:
    paginator = s3_client.get_paginator("list_objects_v2")
    exact_names = {f"{table_name}.csv", f"{table_name} .csv"}
    matches = []

    for page in paginator.paginate(Bucket=bronze_bucket):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.startswith("pricepulse/silver/") or key.startswith("pricepulse/gold/"):
                continue
            if not key.lower().endswith(".csv"):
                continue
            filename = key.split("/")[-1]
            if filename in exact_names or f"/{table_name}/" in f"/{key}":
                matches.append(f"s3://{bronze_bucket}/{key}")

    if not matches:
        raise FileNotFoundError(
            f"Could not locate Bronze CSV for '{table_name}' in s3://{bronze_bucket}"
        )

    if len(matches) > 1:
        raise ValueError(f"Found {len(matches)} Bronze files for '{table_name}', keep only one: {matches}")

    print(f"[{table_name}] Reading Bronze source: {matches[0]}")
    return matches[0]


def read_bronze_csv(table_name: str, expected_cols: list) -> DataFrame:
    matched_path = find_bronze_s3_uri(table_name)

    header_cols = (
        spark.read.option("header", "true")
        .option("inferSchema", "false")
        .csv(matched_path)
        .columns
    )
    schema = StructType(
        [StructField(c, StringType(), True) for c in header_cols]
        + [StructField("_corrupt_record", StringType(), True)]
    )

    df = (
        spark.read.option("header", "true")
        .schema(schema)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .csv(matched_path)
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_run_id", F.lit(run_id))
    )

    for c in header_cols:
        df = df.withColumn(
            c,
            F.when(F.trim(F.col(c)) == "", F.lit(None).cast("string")).otherwise(
                F.trim(F.col(c))
            ),
        )

    missing = [c for c in expected_cols if c not in header_cols]
    if missing:
        raise ValueError(f"Table '{table_name}' missing expected columns: {missing}")

    return df


def split_rejects_and_dedupe(
    df: DataFrame,
    pk_col: str,
    order_cols: list,
    table_name: str,
    silver_root: str,
) -> DataFrame:
    bad_cond = F.col("_corrupt_record").isNotNull() | F.col(pk_col).isNull()
    rejects_df = df.filter(bad_cond).withColumn(
        "reject_reason",
        F.concat_ws(
            "; ",
            F.when(F.col("_corrupt_record").isNotNull(), F.lit("corrupt_csv_row")),
            F.when(F.col(pk_col).isNull(), F.lit(f"null_or_empty_{pk_col}")),
        ),
    )
    # Written even when empty, so the folder always describes the latest run
    rejects_df.write.mode("overwrite").format("parquet").option("compression", "snappy").save(
        f"{silver_root}/_rejects/{table_name}/"
    )

    clean_df = df.filter(~bad_cond)
    order_exprs = [F.col(c).desc_nulls_last() for c in order_cols] + [
        F.col("_source_file").desc(),
        F.xxhash64("*").desc(),
    ]
    w = Window.partitionBy(pk_col).orderBy(*order_exprs)
    return (
        clean_df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "_corrupt_record")
    )


def sync_catalog_table(df: DataFrame, table_name: str, location: str, partition_cols: list):
    glue = boto3.client("glue", region_name=REGION)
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
        glue.get_table(DatabaseName=silver_db, Name=table_name)
        glue.update_table(DatabaseName=silver_db, TableInput=table_input)
    except glue.exceptions.EntityNotFoundException:
        glue.create_table(DatabaseName=silver_db, TableInput=table_input)

    if partition_cols:
        spark.sql(f"MSCK REPAIR TABLE {silver_db}.{table_name} SYNC PARTITIONS")


def write_silver(df: DataFrame, table_name: str, silver_root: str, partition_cols: list = None):
    partition_cols = partition_cols or []
    out_path = f"{silver_root}/{table_name}/"
    if partition_cols:
        df = df.repartition(*partition_cols)  # one file per date instead of one per Spark task
    writer = df.write.mode("overwrite").format("parquet").option("compression", "snappy")
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.save(out_path)
    sync_catalog_table(df, table_name, out_path, partition_cols)


# ==============================================================================
# TABLE TRANSFORMS
# ==============================================================================
def process_stores(silver_root: str):
    raw = read_bronze_csv(
        "stores",
        ["store_id", "store_name", "city", "country", "store_type", "opened_date", "timezone", "is_active"],
    )
    df = split_rejects_and_dedupe(raw, "store_id", ["opened_date", "store_name"], "stores", silver_root)
    out = df.select(
        F.col("store_id").cast("string"),
        F.col("store_name").cast("string"),
        F.col("city").cast("string"),
        F.col("country").cast("string"),
        F.col("store_type").cast("string"),
        F.to_date("opened_date", "yyyy-MM-dd").alias("opened_date"),
        F.col("timezone").cast("string"),
        F.col("is_active").cast("boolean"),
        "_ingested_at",
        "_source_file",
        "_run_id",
    )
    write_silver(out, "stores", silver_root)


def process_suppliers(silver_root: str):
    raw = read_bronze_csv(
        "suppliers",
        ["supplier_id", "supplier_name", "country", "lead_time_days", "payment_terms", "active"],
    )
    df = split_rejects_and_dedupe(raw, "supplier_id", ["supplier_name"], "suppliers", silver_root)
    out = df.select(
        F.col("supplier_id").cast("string"),
        F.col("supplier_name").cast("string"),
        F.col("country").cast("string"),
        F.col("lead_time_days").cast("int").alias("lead_time_days"),
        F.col("payment_terms").cast("string"),
        F.col("active").cast("boolean").alias("is_active"),
        "_ingested_at",
        "_source_file",
        "_run_id",
    )
    write_silver(out, "suppliers", silver_root)


def process_products(silver_root: str):
    raw = read_bronze_csv(
        "products",
        [
            "product_id", "sku", "product_name", "category", "brand", "supplier_id",
            "unit_cost", "list_price", "currency", "tax_rate", "unit", "is_active", "created_at",
        ],
    )
    df = split_rejects_and_dedupe(raw, "product_id", ["created_at"], "products", silver_root)
    cost = F.col("unit_cost").cast("decimal(12,2)")
    price = F.col("list_price").cast("decimal(12,2)")
    margin = (price - cost).cast("decimal(12,2)")
    margin_pct = (
        F.when(price > F.lit(0), ((price - cost) / price) * F.lit(100))
        .otherwise(F.lit(None))
        .cast("decimal(7,2)")
    )

    out = df.select(
        F.col("product_id").cast("string"),
        F.col("sku").cast("string"),
        F.col("product_name").cast("string"),
        F.col("category").cast("string"),
        F.col("brand").cast("string"),
        F.col("supplier_id").cast("string"),
        cost.alias("unit_cost"),
        price.alias("list_price"),
        F.col("currency").cast("string"),
        F.col("tax_rate").cast("decimal(5,4)").alias("tax_rate"),
        F.col("unit").cast("string"),
        F.col("is_active").cast("boolean"),
        F.to_timestamp("created_at").alias("created_at"),
        margin.alias("unit_margin"),
        margin_pct.alias("margin_pct"),
        "_ingested_at",
        "_source_file",
        "_run_id",
    )
    write_silver(out, "products", silver_root)


def process_customers(silver_root: str):
    raw = read_bronze_csv(
        "customers",
        ["customer_id", "customer_segment", "city", "country", "signup_date", "loyalty_tier", "email", "is_active"],
    )
    df = split_rejects_and_dedupe(raw, "customer_id", ["signup_date"], "customers", silver_root)
    out = df.select(
        F.col("customer_id").cast("string"),
        F.col("customer_segment").cast("string"),
        F.col("city").cast("string"),
        F.col("country").cast("string"),
        F.to_date("signup_date", "yyyy-MM-dd").alias("signup_date"),
        F.col("loyalty_tier").cast("string"),
        F.col("email").cast("string"),
        F.col("is_active").cast("boolean"),
        "_ingested_at",
        "_source_file",
        "_run_id",
    )
    write_silver(out, "customers", silver_root)


def process_promotions(silver_root: str):
    raw = read_bronze_csv(
        "promotions",
        ["promotion_id", "promotion_name", "promotion_type", "discount_value", "start_date", "end_date", "channel", "status"],
    )
    df = split_rejects_and_dedupe(raw, "promotion_id", ["end_date", "start_date"], "promotions", silver_root)
    out = df.select(
        F.col("promotion_id").cast("string"),
        F.col("promotion_name").cast("string"),
        F.col("promotion_type").cast("string"),
        F.col("discount_value").cast("decimal(12,2)").alias("discount_value"),
        F.to_date("start_date", "yyyy-MM-dd").alias("start_date"),
        F.to_date("end_date", "yyyy-MM-dd").alias("end_date"),
        F.col("channel").cast("string"),
        F.col("status").cast("string"),
        "_ingested_at",
        "_source_file",
        "_run_id",
    )
    write_silver(out, "promotions", silver_root)


def process_orders(silver_root: str) -> DataFrame:
    raw = read_bronze_csv(
        "orders",
        [
            "order_id", "customer_id", "store_id", "order_timestamp", "order_status",
            "channel", "currency", "subtotal", "tax_amount", "shipping_amount",
            "total_amount", "promotion_id", "source_system", "updated_at",
        ],
    )
    df = split_rejects_and_dedupe(raw, "order_id", ["updated_at", "order_timestamp"], "orders", silver_root)
    order_ts = F.to_timestamp("order_timestamp")
    subtotal = F.col("subtotal").cast("decimal(12,2)")
    tax = F.col("tax_amount").cast("decimal(12,2)")
    shipping = F.col("shipping_amount").cast("decimal(12,2)")
    billed_total = F.col("total_amount").cast("decimal(12,2)")
    recalc_total = (subtotal + tax + shipping).cast("decimal(12,2)")

    out = df.select(
        F.col("order_id").cast("string"),
        F.col("customer_id").cast("string"),
        F.col("store_id").cast("string"),
        order_ts.alias("order_timestamp"),
        F.to_date(F.from_utc_timestamp(order_ts, DEFAULT_TZ)).alias("order_date"),
        F.col("customer_id").isNull().alias("is_guest_checkout"),
        F.col("order_status").cast("string"),
        F.col("channel").cast("string"),
        F.col("currency").cast("string"),
        subtotal.alias("subtotal"),
        tax.alias("tax_amount"),
        shipping.alias("shipping_amount"),
        billed_total.alias("billed_total_amount"),
        recalc_total.alias("recalculated_total_with_shipping"),
        (F.abs(billed_total - recalc_total) > F.lit("0.02")).alias("has_shipping_variance"),
        F.col("promotion_id").cast("string"),
        F.col("source_system").cast("string"),
        F.to_timestamp("updated_at").alias("updated_at"),
        "_ingested_at",
        "_source_file",
        "_run_id",
    )

    write_silver(out, "orders", silver_root, ["order_date"])
    return out


def process_order_lines(silver_root: str, orders_df: DataFrame = None):
    raw = read_bronze_csv(
        "order_lines",
        [
            "order_line_id", "order_id", "product_id", "line_number", "quantity",
            "unit_price", "discount_amount", "line_amount", "currency",
            "promotion_id", "source_updated_at",
        ],
    )
    df = split_rejects_and_dedupe(raw, "order_line_id", ["source_updated_at"], "order_lines", silver_root)

    if orders_df is None:
        orders_df = spark.read.parquet(f"{silver_root}/orders/").select("order_id", "order_timestamp", "order_date")
    else:
        orders_df = orders_df.select("order_id", "order_timestamp", "order_date")

    joined = df.join(F.broadcast(orders_df), on="order_id", how="left")
    out = joined.select(
        F.col("order_line_id").cast("string"),
        F.col("order_id").cast("string"),
        F.col("product_id").cast("string"),
        F.col("line_number").cast("int").alias("line_number"),
        F.col("quantity").cast("int").alias("quantity"),
        F.col("unit_price").cast("decimal(12,2)").alias("unit_price"),
        F.col("discount_amount").cast("decimal(12,2)").alias("discount_amount"),
        F.col("line_amount").cast("decimal(12,2)").alias("line_amount"),
        F.col("currency").cast("string"),
        F.col("promotion_id").cast("string"),
        F.col("order_timestamp"),
        F.coalesce(
            F.col("order_date"),
            F.to_date(F.from_utc_timestamp(F.to_timestamp("source_updated_at"), DEFAULT_TZ)),
        ).alias("order_date"),
        F.to_timestamp("source_updated_at").alias("source_updated_at"),
        "_ingested_at",
        "_source_file",
        "_run_id",
    )
    write_silver(out, "order_lines", silver_root, ["order_date"])


def process_payments(silver_root: str):
    raw = read_bronze_csv(
        "payments",
        [
            "payment_id", "order_id", "payment_method", "payment_status",
            "amount", "currency", "provider", "payment_timestamp", "provider_reference",
        ],
    )
    df = split_rejects_and_dedupe(raw, "payment_id", ["payment_timestamp"], "payments", silver_root)
    pay_ts = F.to_timestamp("payment_timestamp")
    out = df.select(
        F.col("payment_id").cast("string"),
        F.col("order_id").cast("string"),
        F.col("payment_method").cast("string"),
        F.col("payment_status").cast("string"),
        F.col("amount").cast("decimal(12,2)").alias("payment_amount"),
        F.col("currency").cast("string"),
        F.col("provider").cast("string"),
        pay_ts.alias("payment_timestamp"),
        F.to_date(F.from_utc_timestamp(pay_ts, DEFAULT_TZ)).alias("payment_date"),
        F.col("provider_reference").cast("string"),
        "_ingested_at",
        "_source_file",
        "_run_id",
    )
    write_silver(out, "payments", silver_root, ["payment_date"])


def process_returns(silver_root: str):
    raw = read_bronze_csv(
        "returns",
        ["return_id", "order_id", "customer_id", "return_timestamp", "reason", "refund_amount", "return_status"],
    )
    df = split_rejects_and_dedupe(raw, "return_id", ["return_timestamp"], "returns", silver_root)
    ret_ts = F.to_timestamp("return_timestamp")
    out = df.select(
        F.col("return_id").cast("string"),
        F.col("order_id").cast("string"),
        F.col("customer_id").cast("string"),
        F.col("customer_id").isNull().alias("is_guest_return"),
        ret_ts.alias("return_timestamp"),
        F.to_date(F.from_utc_timestamp(ret_ts, DEFAULT_TZ)).alias("return_date"),
        F.col("reason").cast("string"),
        F.col("refund_amount").cast("decimal(12,2)").alias("refund_amount"),
        F.col("return_status").cast("string"),
        "_ingested_at",
        "_source_file",
        "_run_id",
    )
    write_silver(out, "returns", silver_root, ["return_date"])


def process_inventory_snapshots(silver_root: str):
    raw = read_bronze_csv(
        "inventory_snapshots",
        ["snapshot_id", "snapshot_timestamp", "store_id", "product_id", "on_hand_qty", "reserved_qty", "reorder_point", "source_system"],
    )
    df = split_rejects_and_dedupe(raw, "snapshot_id", ["snapshot_timestamp"], "inventory_snapshots", silver_root)
    snap_ts = F.to_timestamp("snapshot_timestamp")
    on_hand = F.col("on_hand_qty").cast("int")
    reserved = F.col("reserved_qty").cast("int")
    reorder = F.col("reorder_point").cast("int")
    raw_avail = on_hand - reserved
    avail = F.greatest(F.lit(0), raw_avail)

    out = df.select(
        F.col("snapshot_id").cast("string"),
        snap_ts.alias("snapshot_timestamp"),
        F.to_date(F.from_utc_timestamp(snap_ts, DEFAULT_TZ)).alias("snapshot_date"),
        F.col("store_id").cast("string"),
        F.col("product_id").cast("string"),
        on_hand.alias("on_hand_qty"),
        reserved.alias("reserved_qty"),
        avail.alias("available_qty"),
        reorder.alias("reorder_point"),
        (raw_avail < F.lit(0)).alias("has_negative_available"),
        (avail <= reorder).alias("is_low_stock"),
        F.col("source_system").cast("string"),
        "_ingested_at",
        "_source_file",
        "_run_id",
    )
    write_silver(out, "inventory_snapshots", silver_root, ["snapshot_date"])


def process_competitor_prices(silver_root: str):
    raw = read_bronze_csv(
        "competitor_prices",
        [
            "observation_id", "competitor_id", "competitor_name", "product_id",
            "store_id", "observed_at", "competitor_price", "currency", "availability", "source",
        ],
    )
    df = split_rejects_and_dedupe(raw, "observation_id", ["observed_at"], "competitor_prices", silver_root)
    obs_ts = F.to_timestamp("observed_at")
    out = df.select(
        F.col("observation_id").cast("string"),
        F.col("competitor_id").cast("string"),
        F.col("competitor_name").cast("string"),
        F.col("product_id").cast("string"),
        F.col("store_id").cast("string"),
        obs_ts.alias("observed_at"),
        F.to_date(F.from_utc_timestamp(obs_ts, DEFAULT_TZ)).alias("observation_date"),
        F.col("competitor_price").cast("decimal(12,2)").alias("competitor_price"),
        F.col("currency").cast("string"),
        F.col("availability").cast("string"),
        F.col("source").cast("string"),
        "_ingested_at",
        "_source_file",
        "_run_id",
    )
    write_silver(out, "competitor_prices", silver_root, ["observation_date"])


def process_price_changes(silver_root: str):
    raw = read_bronze_csv(
        "price_changes",
        ["price_change_id", "product_id", "store_id", "old_price", "new_price", "effective_timestamp", "reason"],
    )
    df = split_rejects_and_dedupe(raw, "price_change_id", ["effective_timestamp"], "price_changes", silver_root)
    eff_ts = F.to_timestamp("effective_timestamp")
    old_p = F.col("old_price").cast("decimal(12,2)")
    new_p = F.col("new_price").cast("decimal(12,2)")

    out = df.select(
        F.col("price_change_id").cast("string"),
        F.col("product_id").cast("string"),
        F.col("store_id").cast("string"),
        old_p.alias("old_price"),
        new_p.alias("new_price"),
        (new_p - old_p).cast("decimal(12,2)").alias("price_delta"),
        eff_ts.alias("effective_timestamp"),
        F.to_date(F.from_utc_timestamp(eff_ts, DEFAULT_TZ)).alias("effective_date"),
        F.col("reason").cast("string"),
        "_ingested_at",
        "_source_file",
        "_run_id",
    )
    write_silver(out, "price_changes", silver_root, ["effective_date"])


# ==============================================================================
# MAIN EXECUTION
# ==============================================================================
PROCESS = {
    "stores": process_stores,
    "suppliers": process_suppliers,
    "products": process_products,
    "customers": process_customers,
    "promotions": process_promotions,
    "payments": process_payments,
    "returns": process_returns,
    "inventory_snapshots": process_inventory_snapshots,
    "competitor_prices": process_competitor_prices,
    "price_changes": process_price_changes,
}


def run_tables(selected: list, silver_root: str):
    orders_cache = None
    if "orders" in selected:
        orders_cache = process_orders(silver_root)

    for tbl in selected:
        if tbl == "order_lines":
            process_order_lines(silver_root, orders_cache)
        elif tbl != "orders":
            PROCESS[tbl](silver_root)


# Glue runs this file as __main__; the tests import it, which starts nothing
if __name__ == "__main__":
    raw_args = getResolvedOptions(sys.argv, ["JOB_NAME"])
    optional_keys = ["--bronze_bucket", "--silver_bucket", "--silver_database", "--tables"]
    extra_args = {}
    for key in optional_keys:
        if key in sys.argv:
            idx = sys.argv.index(key)
            if idx + 1 < len(sys.argv):
                extra_args[key.lstrip("-")] = sys.argv[idx + 1]

    bronze_bucket = extra_args.get("bronze_bucket", BRONZE_BUCKET)
    silver_bucket = extra_args.get("silver_bucket", SILVER_BUCKET)
    silver_db = extra_args.get("silver_database", SILVER_DB)
    tables_arg = extra_args.get("tables", "all").strip()

    sc = SparkContext.getOrCreate()
    glueContext = GlueContext(sc)
    spark = glueContext.spark_session
    job = Job(glueContext)
    job.init(raw_args["JOB_NAME"], raw_args)

    configure_spark(spark)

    run_id = raw_args["JOB_NAME"]
    s3_client = boto3.client("s3", region_name=REGION)
    silver_root = f"s3://{silver_bucket}/pricepulse/silver"
    selected = resolve_tables(tables_arg)
    run_tables(selected, silver_root)
    print(f"Completed Bronze -> Silver for tables: {selected}")
    job.commit()
