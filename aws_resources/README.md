# AWS CloudFormation Deployment Guide

This directory contains AWS CloudFormation templates and scripts for deploying the Reddit Data Pipeline infrastructure.

## Resources Created

The CloudFormation template (`cloudformation-template.yaml`) creates the following AWS resources:

### 1. S3 Buckets
- **RedditDataBucket**: Main bucket for storing Reddit data
  - `raw/` folder: Raw CSV files from Reddit API
  - `processed/` folder: Transformed Parquet files
  - Encryption enabled (AES256)
  - Versioning enabled
  - Lifecycle policies configured
  
- **GlueScriptBucket**: Bucket for Glue job scripts and temporary files
  - `scripts/` folder: ETL scripts
  - `temp/` folder: Temporary Glue job files
  - `spark-logs/` folder: Spark UI logs

### 2. IAM Role
- **GlueServiceRole**: IAM role for Glue jobs and crawler
  - S3 read/write access to both buckets
  - CloudWatch Logs permissions
  - AWS Glue service permissions

### 3. Glue Database
- **RedditGlueDatabase**: Glue Data Catalog database for storing table metadata

### 4. Glue ETL Job
- **RedditETLJob**: PySpark job that transforms Reddit data
  - Reads CSV from `raw/` folder
  - Transforms and enriches data
  - Writes Parquet to `processed/` folder (partitioned by year/month/day)
  - Glue version 4.0, 2 workers (G.1X)

### 5. Glue Crawler
- **RedditDataCrawler**: Automatically catalogs processed data
  - Crawls `processed/` folder
  - Updates schema in Glue Data Catalog
  - Scheduled to run daily at 2 AM UTC

### 6. CloudWatch Log Groups
- Log groups for Glue job and crawler monitoring

## Prerequisites

1. AWS CLI installed and configured
2. AWS account with appropriate permissions
3. Valid AWS credentials configured

## Deployment Steps

### Step 1: Validate the Template

```bash
aws cloudformation validate-template \
  --template-body file://cloudformation-template.yaml
```

### Step 2: Create the Stack

```bash
aws cloudformation create-stack \
  --stack-name reddit-data-pipeline-stack \
  --template-body file://cloudformation-template.yaml \
  --parameters ParameterKey=ProjectName,ParameterValue=reddit-data-pipeline \
               ParameterKey=Environment,ParameterValue=dev \
  --capabilities CAPABILITY_NAMED_IAM \
  --region us-east-1
```

### Step 3: Monitor Stack Creation

```bash
aws cloudformation describe-stacks \
  --stack-name reddit-data-pipeline-stack \
  --query 'Stacks[0].StackStatus'
```

Or use the AWS Console to monitor the stack creation progress.

### Step 4: Upload Glue ETL Script

After the stack is created, upload the transformation script:

```bash
# Get the script bucket name from stack outputs
aws cloudformation describe-stacks \
  --stack-name reddit-data-pipeline-stack \
  --query 'Stacks[0].Outputs[?OutputKey==`GlueScriptBucketName`].OutputValue' \
  --output text

# Upload the script
aws s3 cp reddit_transformation.py s3://<SCRIPT-BUCKET-NAME>/scripts/reddit_transformation.py
```

### Step 5: Verify Deployment

```bash
# Get all stack outputs
aws cloudformation describe-stacks \
  --stack-name reddit-data-pipeline-stack \
  --query 'Stacks[0].Outputs'
```

## Using the Resources

### Running the Glue ETL Job

```bash
# Get the job name
JOB_NAME=$(aws cloudformation describe-stacks \
  --stack-name reddit-data-pipeline-stack \
  --query 'Stacks[0].Outputs[?OutputKey==`GlueETLJobName`].OutputValue' \
  --output text)

# Start the job
aws glue start-job-run --job-name $JOB_NAME
```

### Running the Glue Crawler

```bash
# Get the crawler name
CRAWLER_NAME=$(aws cloudformation describe-stacks \
  --stack-name reddit-data-pipeline-stack \
  --query 'Stacks[0].Outputs[?OutputKey==`GlueCrawlerName`].OutputValue' \
  --output text)

# Start the crawler
aws glue start-crawler --name $CRAWLER_NAME
```

### Querying Data with Athena

After the crawler runs, you can query the data using Athena:

```sql
-- Example query
SELECT 
    post_title,
    score,
    num_comments,
    engagement_score,
    created_date,
    author
FROM reddit_data_pipeline_dev_db.<table_name>
WHERE is_viral = true
ORDER BY score DESC
LIMIT 10;
```

## Stack Updates

To update the stack:

```bash
aws cloudformation update-stack \
  --stack-name reddit-data-pipeline-stack \
  --template-body file://cloudformation-template.yaml \
  --parameters ParameterKey=ProjectName,ParameterValue=reddit-data-pipeline \
               ParameterKey=Environment,ParameterValue=dev \
  --capabilities CAPABILITY_NAMED_IAM
```

## Stack Deletion

To delete all resources:

```bash
# Empty the S3 buckets first
aws s3 rm s3://<DATA-BUCKET-NAME> --recursive
aws s3 rm s3://<SCRIPT-BUCKET-NAME> --recursive

# Delete the stack
aws cloudformation delete-stack --stack-name reddit-data-pipeline-stack
```

## Parameters

- **ProjectName** (default: `reddit-data-pipeline`): Base name for all resources
- **Environment** (default: `dev`): Environment name (dev/staging/prod)

## Outputs

The stack provides the following outputs:

- `S3BucketName`: Main data bucket name
- `S3BucketArn`: Main data bucket ARN
- `RawDataPath`: S3 path for raw data
- `ProcessedDataPath`: S3 path for processed data
- `GlueServiceRoleArn`: Glue IAM role ARN
- `GlueDatabaseName`: Glue database name
- `GlueETLJobName`: Glue ETL job name
- `GlueCrawlerName`: Glue crawler name
- `GlueScriptBucketName`: Glue scripts bucket name

## Cost Considerations

- **S3**: Pay for storage and requests
- **Glue ETL**: Charged per DPU-hour (2 DPUs configured)
- **Glue Crawler**: Charged per DPU-hour when running
- **CloudWatch Logs**: Pay for storage and ingestion

## Troubleshooting

### Glue Job Fails

1. Check CloudWatch Logs: `/aws-glue/jobs/reddit-data-pipeline-etl-job-dev`
2. Verify source data exists in `raw/` folder
3. Check IAM role permissions

### Crawler Doesn't Find Tables

1. Ensure processed data exists in Parquet format
2. Check crawler CloudWatch logs
3. Verify S3 path configuration

### Permission Errors

Ensure the Glue service role has:
- S3 read/write permissions
- CloudWatch Logs permissions
- Glue service permissions

## Integration with Airflow

To integrate with your existing Airflow DAG, use the AWS operators:

```python
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerOperator

# Run Glue job
run_glue_job = GlueJobOperator(
    task_id='run_reddit_transformation',
    job_name='{{ outputs.GlueETLJobName }}',
    aws_conn_id='aws_default'
)

# Run crawler
run_crawler = GlueCrawlerOperator(
    task_id='catalog_processed_data',
    crawler_name='{{ outputs.GlueCrawlerName }}',
    aws_conn_id='aws_default'
)

run_glue_job >> run_crawler
```

## Security Best Practices

1. Enable S3 bucket encryption (already configured)
2. Use IAM roles instead of access keys
3. Enable CloudTrail for auditing
4. Restrict bucket access using bucket policies
5. Enable MFA delete for production environments
6. Regularly rotate credentials
7. Use VPC endpoints for Glue if needed

## Monitoring

- **CloudWatch Metrics**: Monitor Glue job execution times and success rates
- **CloudWatch Alarms**: Set up alarms for job failures
- **S3 Metrics**: Track bucket size and request patterns
- **Cost Explorer**: Monitor AWS costs by service
