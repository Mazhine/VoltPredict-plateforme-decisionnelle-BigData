import glob
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

jars = sorted(glob.glob("/opt/spark-jars/*.jar"))
print("jars:", len(jars))
spark = (
    SparkSession.builder.master("local[2]").appName("smoke")
    .config("spark.jars", ",".join(jars))
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.session.timeZone", "Europe/Paris")
    .config("spark.ui.enabled", "false")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.memory", "1g")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
df = spark.range(0, 1000).withColumn("g", F.col("id") % 7)
df.write.format("delta").mode("overwrite").save("/tmp/delta-smoke")
back = spark.read.format("delta").load("/tmp/delta-smoke")
print("count:", back.count())
print("groups:", back.groupBy("g").count().orderBy("g").collect())
from delta.tables import DeltaTable
print("isDelta:", DeltaTable.isDeltaTable(spark, "/tmp/delta-smoke"))

# MLlib sanity
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import VectorAssembler
train = spark.createDataFrame(
    [(1.0, 1.0), (2.0, 1.0), (3.0, 1.0), (7.0, 0.0), (8.0, 0.0), (9.0, 0.0)],
    ["x", "label"],
)
va = VectorAssembler(inputCols=["x"], outputCol="features")
model = LogisticRegression(maxIter=10).fit(va.transform(train))
print("ml ok:", model.coefficients.toArray())
spark.stop()
print("SMOKE OK")
