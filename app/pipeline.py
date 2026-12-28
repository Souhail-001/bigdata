"""Traitements communs Spark SQL / Iceberg, historique et flux Kafka."""
import gzip
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import time
from pyspark.sql import SparkSession, functions as F
from source import CITIES, CATEGORIES, TOPIC, N
from store import publish

ROOT = os.getenv("HDFS", "hdfs://namenode:9000")
CAT = "spark.sql.catalog.lake"
SCHEMA = "id string, ts string, city string, category string, amount long, status string"


def session():
    spark = (SparkSession.builder.appName("SoukLive")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "6")
             .config("spark.sql.iceberg.vectorization.enabled", "false")
             .config(CAT + ".table-default.write.parquet.compression-codec", "snappy")
             .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
             .config(CAT, "org.apache.iceberg.spark.SparkCatalog")
             .config(CAT + ".type", "hive")
             .config(CAT + ".uri", os.getenv("METASTORE", "thrift://metastore:9083"))
             .config(CAT + ".warehouse", ROOT + "/warehouse")
             .config("spark.hadoop.fs.defaultFS", ROOT)
             .config("spark.hadoop.dfs.replication", "1")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    for layer in ("bronze", "silver", "gold"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{layer}")
    return spark


def parse(raw, scope):
    df = (raw.select("*", F.from_json("payload", SCHEMA).alias("d"))
          .select("*", "d.*").drop("d")
          .withColumn("event_time", F.to_timestamp("ts", "yyyy-MM-dd'T'HH:mm:ssX")))
    pattern = "^B-[0-9]{9}$" if scope == "batch" else "^L-[0-9a-f]{32}$"
    def invalid(expr):
        return ~F.coalesce(expr, F.lit(False))
    reason = (F.when(invalid(F.col("id").rlike(pattern)), "id")
              .when(F.col("event_time").isNull(), "date")
              .when(invalid(F.col("city").isin(CITIES)), "ville")
              .when(invalid(F.col("category").isin(CATEGORIES)), "rayon")
              .when(invalid(F.col("amount").between(1, 10_000_000)), "montant")
              .when(invalid(F.col("status").isin("PAID", "REFUSED")), "statut"))
    return df.withColumn("reason", reason)


def valid(df):
    return (df.filter("reason IS NULL")
            .select("id", "event_time", "city", "category", "amount", "status")
            .dropDuplicates(["id"]))


def aggregate(df, scope):
    granularity = "day" if scope == "batch" else "minute"
    group = df.withColumn("bucket", F.date_trunc(granularity, "event_time"))
    result = group.groupBy("bucket", "city").agg(
        F.count("*").alias("attempts"),
        F.sum((F.col("status") == "REFUSED").cast("long")).alias("refused"),
        F.sum(F.when(F.col("status") == "PAID", F.col("amount")).otherwise(0)).alias("sales"))
    return result.withColumn("alert", F.lit(scope == "live") & (F.col("attempts") >= 30)
                             & (5 * F.col("refused") >= F.col("attempts")))


def replace(df, name, partition=None):
    w = df.writeTo("lake." + name).using("iceberg").tableProperty("format-version", "2").tableProperty("write.parquet.compression-codec", "snappy")
    if partition:
        w = w.partitionedBy(F.days(partition))
    w.createOrReplace()


def serve(spark, scope, quality):
    df = spark.table("lake.gold." + scope)
    if scope == "live":
        # Les 60 dernières minutes observées (y compris la minute en cours).
        last = df.agg(F.max("bucket")).first()[0]
        if last:
            import datetime
            df = df.where(F.col("bucket") >= F.lit(last - datetime.timedelta(minutes=59)))
    rows = (df.withColumn("bucket", F.date_format("bucket", "yyyy-MM-dd HH:mm"))
            .orderBy("bucket", "city").collect())
    return publish(scope, rows, quality)


def batch(spark):
    src = Path(os.getenv("INPUT_FILE", "data/novembre.jsonl.gz"))
    jvm = spark._jvm
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration())
    path = jvm.org.apache.hadoop.fs.Path
    dest = ROOT + "/raw/novembre.jsonl"
    with tempfile.NamedTemporaryFile() as tmp:
        with gzip.open(src, "rb") as stream:
            shutil.copyfileobj(stream, tmp)
        tmp.flush()
        fs.mkdirs(path(ROOT + "/raw"))
        fs.copyFromLocalFile(False, True, path("file:" + tmp.name), path(dest))
    size = fs.getFileStatus(path(dest)).getLen()
    assert size >= 100 * 1024**2
    replace(spark.read.text(dest).selectExpr("value AS payload"), "bronze.batch")
    df = parse(spark.table("lake.bronze.batch"), "batch").cache()
    stats = {r.reason or "ok": r["count"] for r in df.groupBy("reason").count().collect()}
    replace(df.filter("reason IS NOT NULL").select("payload", "reason"), "silver.rejects")
    replace(valid(df), "silver.batch", "event_time")
    df.unpersist()
    clean = spark.table("lake.silver.batch")
    replace(aggregate(clean, "batch"), "gold.batch")
    accepted = clean.count()
    q = dict(raw=sum(stats.values()), rejected=sum(stats.values()) - stats["ok"],
             duplicates=stats["ok"] - accepted, accepted=accepted, bytes=size,
             reasons={k:v for k,v in stats.items() if k != "ok"})
    assert (q["raw"], q["rejected"], q["duplicates"], accepted) == (N+1200, 3600, 1200, N-3600)
    assert spark.table("lake.gold.batch").agg(F.sum("attempts")).first()[0] == accepted
    serve(spark, "batch", q)


def insert_new(spark, df, layer, condition):
    df.createOrReplaceTempView("incoming")
    spark.sql(f"""MERGE INTO lake.{layer}.live t USING incoming s ON {condition}
                  WHEN NOT MATCHED THEN INSERT *""")


def handle(raw, epoch):
    if raw.isEmpty():
        return
    spark = raw.sparkSession
    parsed = parse(raw, "live").cache()
    try:
        insert_new(spark, parsed.select("part", "pos", "payload", "reason"),
                   "bronze", "t.part = s.part AND t.pos = s.pos")
        insert_new(spark, valid(parsed), "silver", "t.id = s.id")
    finally:
        parsed.unpersist()
    clean = spark.table("lake.silver.live")
    replace(aggregate(clean, "live"), "gold.live")
    info = spark.sql("""SELECT count(*) AS raw, count(reason) AS rejected
                        FROM lake.bronze.live""").first()
    n = clean.count()
    serve(spark, "live", dict(epoch=epoch, raw=info.raw, rejected=info.rejected,
                              accepted=n, duplicates=info.raw - info.rejected - n))


def stream(spark, once=False):
    spark.sql("""CREATE TABLE IF NOT EXISTS lake.bronze.live
        (part INT, pos BIGINT, payload STRING, reason STRING) USING iceberg
        TBLPROPERTIES ('format-version'='2')""")
    spark.sql("""CREATE TABLE IF NOT EXISTS lake.silver.live
        (id STRING, event_time TIMESTAMP, city STRING, category STRING, amount BIGINT, status STRING)
        USING iceberg PARTITIONED BY (days(event_time)) TBLPROPERTIES ('format-version'='2')""")
    df = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", os.getenv("BROKERS", "kafka:9092"))
          .option("subscribe", TOPIC).option("startingOffsets", "earliest")
          .option("maxOffsetsPerTrigger", 5000).load()
          .selectExpr("partition AS part", "offset AS pos", "CAST(value AS STRING) AS payload"))
    writer = df.writeStream.option("checkpointLocation", ROOT + "/checkpoints/payments").foreachBatch(handle)
    writer = writer.trigger(availableNow=True) if once else writer.trigger(processingTime="15 seconds")
    writer.start().awaitTermination()


if __name__ == "__main__":
    mode = sys.argv[1]
    before = time.monotonic()
    s = session()
    try:
        if mode == "batch":
            batch(s)
        elif mode in ("stream", "once"):
            stream(s, mode == "once")
        else:
            raise ValueError(mode)
        print("SECONDS", round(time.monotonic()-before, 2))
    finally:
        s.stop()
