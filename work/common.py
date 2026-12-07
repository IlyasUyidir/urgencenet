from pyspark.sql import SparkSession
from pyspark.sql.types import *

JARS = "/work/jars/*"

def get_spark(name="UrgenceNet"):
    return (SparkSession.builder.appName(name)
        .master("spark://spark-master:7077")
        .config("spark.driver.host", "jupyter")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.executor.memory", "768m")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.extraClassPath", JARS)
        .config("spark.executor.extraClassPath", JARS)
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate())

ev_schema = StructType([
    StructField("visit_id", StringType()), StructField("patient_id", StringType()),
    StructField("facility_id", StringType()), StructField("city", StringType()),
    StructField("status", StringType()), StructField("priority", IntegerType()),
    StructField("wait_minutes", IntegerType()), StructField("department", StringType()),
    StructField("desk_id", StringType()), StructField("transfer_to", StringType()),
    StructField("event_time", TimestampType())])

fac_schema = StructType([
    StructField("facility_id", StringType()), StructField("name", StringType()),
    StructField("city", StringType()), StructField("hospital_group", StringType()),
    StructField("type", StringType()), StructField("beds", IntegerType()),
    StructField("latitude", DoubleType()), StructField("longitude", DoubleType())])
