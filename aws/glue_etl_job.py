"""AWS Glue (PySpark) version of src/pipeline.py - bronze S3 -> silver S3 (Parquet).

Job parameters: --bronze_path s3://<bucket>/bronze/orders/
                --silver_path s3://<bucket>/silver/orders/
                --quarantine_path s3://<bucket>/quarantine/orders/
"""
import sys
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "bronze_path", "silver_path", "quarantine_path"])
sc = SparkContext(); glue = GlueContext(sc); spark = glue.spark_session
job = Job(glue); job.init(args["JOB_NAME"], args)

df = spark.read.option("header", True).csv(args["bronze_path"])
df = df.withColumn("quantity", F.col("quantity").cast("int")) \
       .withColumn("unit_price", F.col("unit_price").cast("double")) \
       .withColumn("order_date", F.to_date("order_date"))

valid = (F.col("customer_id").isNotNull() & F.col("order_date").isNotNull()
         & (F.col("quantity") > 0))
clean = df.filter(valid).dropDuplicates(["order_id"]) \
          .withColumn("revenue", F.round(F.col("quantity") * F.col("unit_price"), 2))
bad = df.filter(~valid)

clean.write.mode("overwrite").partitionBy("order_date").parquet(args["silver_path"])
bad.write.mode("overwrite").json(args["quarantine_path"])
job.commit()
