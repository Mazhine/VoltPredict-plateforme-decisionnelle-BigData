"""Utilitaires Spark / Delta partages par tous les jobs VoltPredict."""
from __future__ import annotations

import glob
import os
import sys

from pyspark.sql import SparkSession

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
from config import settings as S  # noqa: E402

PACKAGES = ",".join([
    "io.delta:delta-spark_2.12:3.2.0",
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3",
    "org.postgresql:postgresql:42.7.3",
    "org.apache.hadoop:hadoop-aws:3.3.4",
    "com.amazonaws:aws-java-sdk-bundle:1.12.262",
])


def get_spark(app_name: str, shuffle_partitions: int = 4, driver_memory: str | None = None,
              include_kafka: bool = True) -> SparkSession:
    """Cree une SparkSession configuree Delta + S3A (MinIO) + fuseau Europe/Paris."""
    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[4]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "Europe/Paris")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.ui.enabled", "false")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
    )
    if driver_memory:
        builder = builder.config("spark.driver.memory", driver_memory)
    else:
        builder = builder.config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "3g"))
    builder = builder.config("spark.driver.maxResultSize", os.getenv("SPARK_MAX_RESULT_SIZE", "1g"))

    jars_dir = os.getenv("SPARK_EXTRA_JARS_DIR", "")
    jars = sorted(glob.glob(os.path.join(jars_dir, "*.jar"))) if jars_dir and os.path.isdir(jars_dir) else []
    pkgs = PACKAGES if include_kafka else ",".join(PACKAGES.split(",")[:1] + PACKAGES.split(",")[2:])
    if jars:
        builder = builder.config("spark.jars", ",".join(jars))
    else:
        builder = builder.config("spark.jars.packages", pkgs)
        ivy = os.getenv("SPARK_IVY_DIR")
        if ivy:
            builder = builder.config("spark.jars.ivy", ivy)

    # Acces objet S3A (MinIO)
    if S.LAKEHOUSE_ROOT.startswith("s3a://"):
        builder = builder \
            .config("spark.hadoop.fs.s3a.endpoint", S.MINIO_ENDPOINT) \
            .config("spark.hadoop.fs.s3a.access.key", S.MINIO_ACCESS_KEY) \
            .config("spark.hadoop.fs.s3a.secret.key", S.MINIO_SECRET_KEY) \
            .config("spark.hadoop.fs.s3a.path.style.access", "true") \
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
            .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                    "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider") \
            .config("spark.hadoop.fs.s3a.connection.maximum", "50") \
            .config("spark.hadoop.fs.s3a.fast.upload", "true")

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark


def table_exists(spark: SparkSession, path: str) -> bool:
    from delta.tables import DeltaTable
    try:
        return DeltaTable.isDeltaTable(spark, path)
    except Exception:  # noqa: BLE001
        return False


def read_delta(spark: SparkSession, path: str):
    return spark.read.format("delta").load(path)


def write_delta(df, path: str, mode: str = "overwrite", partition_by: list[str] | None = None,
                merge_schema: bool = False):
    writer = df.write.format("delta").mode(mode)
    if merge_schema:
        writer = writer.option("mergeSchema", "true")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(path)


def upsert_delta(spark: SparkSession, df, path: str, key: str | list[str], delete_col: str | None = None):
    """MERGE upsert idempotent dans une table Delta (creee si absente).

    Si `delete_col` est fourni (ex: '__deleted'), les lignes marquees true sont supprimees.
    Le DataFrame source doit avoir une cle unique.
    """
    from delta.tables import DeltaTable
    keys = [key] if isinstance(key, str) else list(key)
    if not table_exists(spark, path):
        out = df.drop(delete_col) if delete_col else df
        write_delta(out, path, mode="overwrite")
        return
    cond = " AND ".join([f"t.`{k}` = s.`{k}`" for k in keys])
    dt = DeltaTable.forPath(spark, path)
    m = dt.alias("t").merge(df.alias("s"), cond)
    if delete_col:
        m = m.whenMatchedDelete(condition=f"s.`{delete_col}` = 'true'")
    cols = [c for c in df.columns if c != delete_col]
    set_map = {c: f"s.`{c}`" for c in cols}
    insert_map = {c: f"s.`{c}`" for c in cols}
    m = m.whenMatchedUpdate(set=set_map).whenNotMatchedInsert(values=insert_map)
    m.execute()
