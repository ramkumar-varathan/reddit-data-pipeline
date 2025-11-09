"""
AWS Glue ETL Script for Reddit Data Transformation
This script reads raw Reddit data from S3, transforms it, and writes to the processed folder
"""

import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime

# Get job parameters
args = getResolvedOptions(sys.argv, [
    'JOB_NAME',
    'SOURCE_S3_PATH',
    'TARGET_S3_PATH',
    'DATABASE_NAME'
])

# Initialize Glue context
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Source and target paths
source_path = args['SOURCE_S3_PATH']
target_path = args['TARGET_S3_PATH']
database_name = args['DATABASE_NAME']

print(f"Starting ETL job: {args['JOB_NAME']}")
print(f"Source path: {source_path}")
print(f"Target path: {target_path}")

try:
    # Read raw CSV data from S3
    df = spark.read.format("csv") \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .load(source_path)
    
    print(f"Read {df.count()} records from source")
    
    # Data transformations
    transformed_df = df.select(
        col("post_id").cast(StringType()),
        col("post_title").cast(StringType()),
        col("score").cast(IntegerType()),
        col("num_comments").cast(IntegerType()),
        col("created_utc").cast(LongType()),
        col("url").cast(StringType()),
        col("author").cast(StringType()),
        col("over_18").cast(BooleanType()),
        col("stickied").cast(BooleanType())
    )
    
    # Add derived columns
    transformed_df = transformed_df \
        .withColumn("created_date", from_unixtime(col("created_utc")).cast(DateType())) \
        .withColumn("created_timestamp", from_unixtime(col("created_utc")).cast(TimestampType())) \
        .withColumn("year", year(from_unixtime(col("created_utc")))) \
        .withColumn("month", month(from_unixtime(col("created_utc")))) \
        .withColumn("day", dayofmonth(from_unixtime(col("created_utc")))) \
        .withColumn("engagement_score", col("score") + col("num_comments")) \
        .withColumn("is_viral", when(col("score") > 1000, True).otherwise(False)) \
        .withColumn("processing_timestamp", current_timestamp())
    
    # Remove duplicates based on post_id
    transformed_df = transformed_df.dropDuplicates(["post_id"])
    
    # Filter out invalid records
    transformed_df = transformed_df.filter(
        (col("post_id").isNotNull()) & 
        (col("post_title").isNotNull()) &
        (col("created_utc").isNotNull())
    )
    
    print(f"Transformed {transformed_df.count()} records")
    
    # Write to S3 in Parquet format partitioned by year, month, day
    transformed_df.write \
        .mode("append") \
        .partitionBy("year", "month", "day") \
        .format("parquet") \
        .option("compression", "snappy") \
        .save(target_path)
    
    print(f"Successfully wrote data to {target_path}")
    
    # Print some statistics
    print("=== ETL Job Statistics ===")
    print(f"Total records processed: {transformed_df.count()}")
    print(f"Date range: {transformed_df.agg(min('created_date'), max('created_date')).collect()[0]}")
    print(f"Unique authors: {transformed_df.select('author').distinct().count()}")
    print(f"Viral posts (score > 1000): {transformed_df.filter(col('is_viral') == True).count()}")
    
except Exception as e:
    print(f"Error during ETL processing: {str(e)}")
    raise e

finally:
    job.commit()
    print("Job completed successfully")
