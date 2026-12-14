import sys

import boto3
from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# ---------------- configuration ----------------
BRONZE_PATH = "s3://nandy-pricepulse-bronze/pricepulse/streaming/pos_bills/"
SILVER_ROOT = "s3://nandy-pricepulse-silver/pricepulse/silver"
GOLD_ROOT = "s3://nandy-pricepulse-gold/pricepulse/gold"
SILVER_DB = "pricepulse_silver"
GOLD_DB = "pricepulse_gold"
REDSHIFT_CONN = "pricepulse-redshift-conn"
REDSHIFT_SCHEMA = "gold"
REDSHIFT_TEMP_DIR = "s3://nandy-pricepulse-gold/pricepulse/temp/redshift_staging/"
DEFAULT_TZ = "Asia/Kolkata"
MAX_SK_MOD = 9223372036854775807  # same as Silver->Gold, so keys match the dimensions

args = getResolvedOptions(sys.argv, ["JOB_NAME"])
sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)
spark.conf.set("spark.sql.session.timeZone", "UTC")
# overwrite + partitionBy replaces ONLY the date folders being written, not the whole table
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
glue_client = boto3.client("glue", region_name="us-east-1")


def sk_expr(col):
    return F.pmod(F.xxhash64(F.trim(col)), F.lit(MAX_SK_MOD)).cast("long")


def sync_catalog(df: DataFrame, database: str, table_name: str, location: str, partition_cols: list):
    """Create/update the table in the Glue Data Catalog (same approach as your batch jobs)."""
    part = set(partition_cols)
    table_input = {
        "Name": table_name,
        "TableType": "EXTERNAL_TABLE",
        "Parameters": {"classification": "parquet", "EXTERNAL": "TRUE"},
        "StorageDescriptor": {
            "Columns": [{"Name": f.name, "Type": f.dataType.simpleString()} for f in df.schema.fields if f.name not in part],
            "Location": location,
            "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
            "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
            "SerdeInfo": {"SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"},
        },
        "PartitionKeys": [{"Name": f.name, "Type": f.dataType.simpleString()} for f in df.schema.fields if f.name in part],
    }
    try:
        glue_client.get_table(DatabaseName=database, Name=table_name)
        glue_client.update_table(DatabaseName=database, TableInput=table_input)
    except glue_client.exceptions.EntityNotFoundException:
        glue_client.create_table(DatabaseName=database, TableInput=table_input)
    spark.sql(f"MSCK REPAIR TABLE {database}.{table_name}")  # register new bill_date folders


def publish_gold_s3(silver_name: str, gold_name: str, key: str, dates: list, order_cols: list = None):
    """Rebuild the Gold S3 partitions for the dates in this batch, with exactly one row per key.

    order_cols decides which copy to keep (first wins); without it, any copy is kept.
    """
    silver = spark.read.parquet(f"{SILVER_ROOT}/{silver_name}/").filter(F.col("bill_date").isin(dates))
    # Silver may hold a repeat after a retried run; Gold must not
    if order_cols:
        newest = Window.partitionBy(key).orderBy(*order_cols)
        gold = silver.withColumn("_rn", F.row_number().over(newest)).filter("_rn = 1").drop("_rn")
    else:
        gold = silver.dropDuplicates([key])
    path = f"{GOLD_ROOT}/{gold_name}/"
    gold.write.mode("overwrite").partitionBy("bill_date").parquet(path)  # dynamic: only these dates
    sync_catalog(gold, GOLD_DB, gold_name, path, ["bill_date"])


def upsert_to_redshift(df: DataFrame, table_name: str, merge_key: str):
    """Same staging-table + DELETE/INSERT pattern as the Silver->Gold job."""
    target = f"{REDSHIFT_SCHEMA}.{table_name}"
    stage = f"{REDSHIFT_SCHEMA}.stg_{table_name}"
    cols = ", ".join(df.columns)
    post_sql = f"""
    BEGIN;
    DELETE FROM {target} WHERE {merge_key} IN (SELECT {merge_key} FROM {stage});
    INSERT INTO {target} ({cols}) SELECT {cols} FROM {stage};
    DROP TABLE IF EXISTS {stage};
    COMMIT;
    """
    glueContext.write_dynamic_frame.from_options(
        frame=DynamicFrame.fromDF(df, glueContext, f"rs_{table_name}"),
        connection_type="redshift",
        connection_options={
            "useConnectionProperties": "true",
            "connectionName": REDSHIFT_CONN,
            "dbtable": stage,
            "redshiftTmpDir": f"{REDSHIFT_TEMP_DIR}{table_name}/",
            "preactions": f"DROP TABLE IF EXISTS {stage}; CREATE TABLE {stage} (LIKE {target});",
            "postactions": post_sql,
        },
        transformation_ctx=f"write_rs_{table_name}",
    )


# ---------------- read ONLY new files (job bookmark) ----------------
source = glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={"paths": [BRONZE_PATH], "recurse": True},
    format="json",
    transformation_ctx="pos_bills_source",  # the bookmark is tracked under this name
)
raw = source.toDF()

if raw.limit(1).count() == 0:
    print("No new bills since the last run. Nothing to do.")
else:
    # ---------- de-duplicate: one row per event_id ----------
    w = Window.partitionBy("event_id").orderBy(F.col("event_ts").desc())
    bills = (
        raw.filter(F.col("event_id").isNotNull())
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    ev_ts = F.to_timestamp("event_ts")
    bill_date = F.to_date(F.from_utc_timestamp(ev_ts, DEFAULT_TZ))  # Indian business day, like Silver
    date_sk = F.date_format(bill_date, "yyyyMMdd").cast("int")

    bills_out = bills.select(
        F.col("event_id").cast("string"),
        F.col("invoice_id").cast("string"),
        F.col("store_id").cast("string"),
        sk_expr(F.col("store_id")).alias("store_sk"),
        date_sk.alias("date_sk"),
        ev_ts.alias("event_ts"),
        F.col("payment_mode").cast("string"),
        F.col("payment_status").cast("string"),
        F.col("line_count").cast("int"),
        F.col("item_count").cast("int"),
        F.col("subtotal_amt").cast("decimal(12,2)"),
        F.col("discount_pct").cast("decimal(5,2)"),
        F.col("discount_amt").cast("decimal(12,2)"),
        F.col("taxable_amt").cast("decimal(12,2)"),
        F.col("gst_amt").cast("decimal(12,2)"),
        F.col("round_off_amt").cast("decimal(12,2)"),
        F.col("total_amt").cast("decimal(12,2)"),
        F.current_timestamp().alias("ingested_at"),
        bill_date.alias("bill_date"),
    )

    # ---------- one row per bill line ----------
    lines = bills.select(
        "event_id", "invoice_id", "store_id", "event_ts", F.explode("lines").alias("l")
    )
    lines_out = lines.select(
        F.concat_ws("-", F.col("event_id"), F.col("l.line_item_seq").cast("string")).alias("bill_line_id"),
        F.col("event_id").cast("string"),
        F.col("invoice_id").cast("string"),
        F.col("store_id").cast("string"),
        sk_expr(F.col("store_id")).alias("store_sk"),
        F.col("l.product_id").cast("string").alias("product_id"),
        sk_expr(F.col("l.product_id")).alias("product_sk"),
        date_sk.alias("date_sk"),
        F.col("l.line_item_seq").cast("int").alias("line_item_seq"),
        F.col("l.qty").cast("int").alias("qty"),
        F.col("l.unit_price").cast("decimal(12,2)").alias("unit_price"),
        F.col("l.unit_cost").cast("decimal(12,2)").alias("unit_cost"),
        F.col("l.line_subtotal_amt").cast("decimal(12,2)").alias("line_subtotal_amt"),
        F.col("l.line_discount_amt").cast("decimal(12,2)").alias("line_discount_amt"),
        F.col("l.line_taxable_amt").cast("decimal(12,2)").alias("line_taxable_amt"),
        F.col("l.line_gst_amt").cast("decimal(12,2)").alias("line_gst_amt"),
        F.col("l.line_net_amt").cast("decimal(12,2)").alias("line_net_amt"),
        F.col("l.inventory_effect.new_stock_qty").cast("int").alias("stock_after_sale"),
        bill_date.alias("bill_date"),
    )

    # ---------- Silver copy (append: each run adds only the new bills) ----------
    bills_out.write.mode("append").partitionBy("bill_date").parquet(f"{SILVER_ROOT}/pos_bills/")
    lines_out.write.mode("append").partitionBy("bill_date").parquet(f"{SILVER_ROOT}/pos_bill_lines/")
    sync_catalog(bills_out, SILVER_DB, "pos_bills", f"{SILVER_ROOT}/pos_bills/", ["bill_date"])
    sync_catalog(lines_out, SILVER_DB, "pos_bill_lines", f"{SILVER_ROOT}/pos_bill_lines/", ["bill_date"])

    # ---------- Gold copy in S3 (lakehouse): rebuild only the days touched by this batch ----------
    touched_dates = [r["bill_date"] for r in bills_out.select("bill_date").distinct().collect()]
    publish_gold_s3("pos_bills", "gold_fact_pos_bills", "event_id", touched_dates,
                    [F.col("event_ts").desc(), F.col("ingested_at").desc()])
    # pos_bill_lines has no timestamp column, so it cannot be sorted by newest
    publish_gold_s3("pos_bill_lines", "gold_fact_pos_bill_lines", "bill_line_id", touched_dates)

    # ---------- Redshift (idempotent upsert) ----------
    upsert_to_redshift(bills_out, "gold_fact_pos_bills", "event_id")
    upsert_to_redshift(lines_out, "gold_fact_pos_bill_lines", "bill_line_id")
    print(f"Loaded {bills_out.count()} bills and {lines_out.count()} lines.")

job.commit()  # saves the bookmark: these files won't be read again