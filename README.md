# Reddit Data Pipeline 🚀

A production-ready data pipeline built with **Apache Airflow** (deployed on **Astronomer**) that extracts data from Reddit, stores it in **AWS S3**, transforms it using **AWS Glue ETL**, catalogs it with **AWS Glue Crawler**, and makes it queryable via **Amazon Athena** and **Amazon Redshift**.

![Architecture](./asset/architecture-diagram.jpg)

## 📋 Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Features](#features)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Prerequisites](#prerequisites)
- [Setup & Installation](#setup--installation)
- [Configuration](#configuration)
- [Deployment](#deployment)
- [Usage](#usage)
- [AWS Infrastructure](#aws-infrastructure)
- [Monitoring](#monitoring)
- [Development](#development)
- [Troubleshooting](#troubleshooting)
- [Contributing](#contributing)

## 🔍 Overview

This project implements an end-to-end data engineering pipeline that:

1. **Extracts** Reddit posts from specified subreddits using the Reddit API (PRAW)
2. **Transforms** the raw data into structured formats
3. **Loads** the data to AWS S3 in CSV format (raw layer)
4. **Transforms** the data using AWS Glue ETL jobs into optimized Parquet format (processed layer)
5. **Catalogs** the schema using AWS Glue Crawler for data discovery
6. **Queries** the data using Amazon Athena and Amazon Redshift for analytics

The entire workflow is orchestrated using **Apache Airflow** deployed on the **Astronomer** platform.

## ✨ Features

- **Automated Data Extraction**: Scheduled Reddit data extraction from any subreddit
- **Scalable Storage**: Raw and processed data layers in S3
- **Data Transformation**: PySpark-based ETL with data quality checks
- **Schema Evolution**: Automatic schema detection and updates
- **Partitioned Storage**: Optimized Parquet files partitioned by date
- **Serverless Queries**: SQL analytics via Athena
- **Monitoring**: CloudWatch integration for logs and metrics
- **Infrastructure as Code**: CloudFormation templates for reproducible deployments
- **Containerized Workflows**: Docker-based Airflow on Astronomer
- **Environment Management**: Configurable for dev/staging/prod

## 🛠️ Tech Stack

### Orchestration
- **Apache Airflow 2.x** - Workflow orchestration
- **Astronomer** - Airflow deployment platform
- **Docker** - Containerization

### Data Processing
- **Python 3.x** - Primary programming language
- **PRAW** - Reddit API wrapper
- **Pandas** - Data manipulation
- **PySpark** - Distributed data processing

### AWS Services
- **S3** - Data lake storage
- **Glue** - ETL jobs and data catalog
- **Glue Crawler** - Schema discovery
- **Athena** - SQL analytics
- **CloudWatch** - Logging and monitoring
- **IAM** - Access management
- **CloudFormation** - Infrastructure as Code

## 📁 Project Structure

```
RedditDataPipeline/
├── dags/                           # Airflow DAG definitions
│   ├── reddit_dag.py              # Main Reddit pipeline DAG
│   └── exampledag.py              # Example DAG
├── etls/                          # ETL logic modules
│   ├── reddit_etl.py              # Reddit data extraction & transformation
│   └── aws_s3_etl.py              # S3 upload logic
├── pipelines/                     # Pipeline orchestration
│   ├── extract_reddit_pipeline.py # Reddit extraction pipeline
│   └── aws_s3_pipeline.py         # S3 upload pipeline
├── utils/                         # Utility modules
│   └── constants.py               # Configuration constants
├── config/                        # Configuration files
│   └── config.conf                # API keys and settings
├── aws_resources/                 # AWS infrastructure
│   ├── cloudformation-template.yaml  # CloudFormation template
│   ├── reddit_transformation.py      # Glue ETL script
│   └── README.md                     # AWS deployment guide
├── include/                       # Additional resources
│   └── output/                    # Local output directory
├── tests/                         # Unit tests
│   └── dags/
│       └── test_dag_example.py
├── Dockerfile                     # Astronomer runtime image
├── requirements.txt               # Python dependencies
├── packages.txt                   # System packages
├── airflow_settings.yaml          # Airflow configurations
└── README.md                      # This file
```

## 📋 Prerequisites

### Local Development
- Python 3.8+
- Docker Desktop
- Astronomer CLI
- AWS CLI
- Git

### AWS Account
- AWS account with appropriate permissions
- AWS CLI configured with credentials

### API Access
- Reddit API credentials (client ID & secret)

## 🚀 Setup & Installation

### 1. Clone the Repository

```bash
git clone https://github.com/yourusername/RedditDataPipeline.git
cd RedditDataPipeline
```

### 2. Install Astronomer CLI

```bash
# macOS/Linux
curl -sSL install.astronomer.io | sudo bash -s

# Windows (PowerShell)
winget install -e --id Astronomer.Astro
```

### 3. Initialize Astronomer Project

The project is already initialized. Verify with:

```bash
astro dev init
```

### 4. Create Configuration File

Create `config/config.conf`:

### 5. Get Reddit API Credentials

1. Go to https://www.reddit.com/prefs/apps
2. Click "Create App" or "Create Another App"
3. Select "script" as the app type
4. Note your `client_id` and `client_secret`

## ⚙️ Configuration

### Airflow Variables

Set these in the Airflow UI or via CLI:

```bash
astro dev start
# Access Airflow UI at http://localhost:8080
# Username: admin, Password: admin
```

Navigate to Admin → Variables and add:
- `reddit_subreddit`: Target subreddit (default: dataengineering)
- `reddit_time_filter`: Time filter (day/week/month/year)
- `reddit_post_limit`: Number of posts to fetch

### Environment Variables

Add to `.env` file (create if doesn't exist):

```env
AIRFLOW__CORE__LOAD_EXAMPLES=False
AIRFLOW__WEBSERVER__EXPOSE_CONFIG=True
```

## 📦 Deployment

### Local Development (Astronomer)

```bash
# Start Airflow locally
astro dev start

# View running containers
docker ps

# Access Airflow UI
# http://localhost:8080 (admin/admin)

# Stop Airflow
astro dev stop
```

### Deploy to Astronomer Cloud

```bash
# Login to Astronomer
astro login

# Deploy to your workspace
astro deploy

# View deployment logs
astro logs
```

### Deploy AWS Infrastructure

See detailed instructions in `aws_resources/README.md`:

```bash
cd aws_resources

# Validate CloudFormation template
aws cloudformation validate-template --template-body file://cloudformation-template.yaml

# Deploy stack
aws cloudformation create-stack \
  --stack-name reddit-data-pipeline-stack \
  --template-body file://cloudformation-template.yaml \
  --parameters ParameterKey=ProjectName,ParameterValue=reddit-data-pipeline \
               ParameterKey=Environment,ParameterValue=dev \
  --capabilities CAPABILITY_NAMED_IAM

# Upload Glue ETL script
aws s3 cp reddit_transformation.py s3://YOUR-SCRIPT-BUCKET/scripts/
```

## 🎯 Usage

### Running the Pipeline

The DAG runs automatically on schedule (`@daily`), or trigger manually:

```bash
# Via Astronomer CLI
astro dev run dags trigger etl_reddit_pipeline

# Via Airflow UI
# Navigate to DAGs → etl_reddit_pipeline → Trigger DAG
```

### Running AWS Glue Job

```bash
# Get job name from CloudFormation outputs
JOB_NAME=$(aws cloudformation describe-stacks \
  --stack-name reddit-data-pipeline-stack \
  --query 'Stacks[0].Outputs[?OutputKey==`GlueETLJobName`].OutputValue' \
  --output text)

# Start the job
aws glue start-job-run --job-name $JOB_NAME
```

### Running Glue Crawler

```bash
# Get crawler name
CRAWLER_NAME=$(aws cloudformation describe-stacks \
  --stack-name reddit-data-pipeline-stack \
  --query 'Stacks[0].Outputs[?OutputKey==`GlueCrawlerName`].OutputValue' \
  --output text)

# Start crawler
aws glue start-crawler --name $CRAWLER_NAME
```

### Querying Data with Athena

```sql
-- Find viral posts
SELECT 
    post_title,
    score,
    num_comments,
    engagement_score,
    author,
    created_date
FROM reddit_data_pipeline_dev_db.processed_reddit_data
WHERE is_viral = true
ORDER BY score DESC
LIMIT 10;

-- Daily post statistics
SELECT 
    created_date,
    COUNT(*) as total_posts,
    AVG(score) as avg_score,
    AVG(num_comments) as avg_comments,
    MAX(score) as max_score
FROM reddit_data_pipeline_dev_db.processed_reddit_data
GROUP BY created_date
ORDER BY created_date DESC;

-- Top authors by engagement
SELECT 
    author,
    COUNT(*) as post_count,
    SUM(engagement_score) as total_engagement,
    AVG(score) as avg_score
FROM reddit_data_pipeline_dev_db.processed_reddit_data
WHERE author IS NOT NULL
GROUP BY author
ORDER BY total_engagement DESC
LIMIT 20;
```

## 🏢 AWS Infrastructure

The CloudFormation template creates:

- **S3 Buckets**: Data storage with encryption and lifecycle policies
- **IAM Roles**: Secure access for Glue services
- **Glue Database**: Data catalog database
- **Glue ETL Job**: PySpark transformation job
- **Glue Crawler**: Automatic schema detection
- **CloudWatch Log Groups**: Monitoring and logging

See `aws_resources/README.md` for detailed documentation.

## 📊 Monitoring

### Airflow Monitoring

- **UI Dashboard**: http://localhost:8080 (local) or Astronomer Cloud URL
- **Task Logs**: View in Airflow UI under each task instance
- **DAG Runs**: Monitor success/failure rates

### AWS Monitoring

- **CloudWatch Logs**: 
  - `/aws-glue/jobs/reddit-data-pipeline-etl-job-dev`
  - `/aws-glue/crawlers/reddit-data-pipeline-crawler-dev`
- **Glue Console**: Job metrics and crawler status
- **S3 Metrics**: Storage and request metrics

### Alerts

Set up CloudWatch alarms for:
- Glue job failures
- Crawler errors
- S3 bucket size thresholds
- Airflow DAG failures

### Testing Locally

```bash
# Start Airflow
astro dev start

# Run pytest
astro dev pytest

# Restart after code changes
astro dev restart
```

### Code Style

```bash
# Install development dependencies
pip install black flake8 pytest

# Format code
black .

# Lint code
flake8 .
```

## 🐛 Troubleshooting

### Common Issues

**1. Reddit API Authentication Failed**
- Verify credentials in `config/config.conf`
- Check Reddit app status at https://www.reddit.com/prefs/apps

**2. S3 Upload Fails**
- Verify AWS credentials
- Check IAM permissions
- Ensure bucket exists

**3. Glue Job Fails**
- Check CloudWatch logs
- Verify source data exists in `raw/` folder
- Validate Parquet schema compatibility

**4. Airflow DAG Not Appearing**
- Check for syntax errors: `astro dev run dags list`
- View scheduler logs: `astro dev logs --scheduler`

**5. Astronomer Deploy Fails**
- Verify login: `astro login`
- Check workspace access
- Review deployment logs

### Logs

```bash
# View all Airflow logs
astro dev logs

# View specific service logs
astro dev logs --scheduler
astro dev logs --webserver
astro dev logs --triggerer

# View AWS Glue logs
aws logs tail /aws-glue/jobs/reddit-data-pipeline-etl-job-dev --follow
```

## 📚 Additional Resources

- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [Astronomer Documentation](https://docs.astronomer.io/)
- [AWS Glue Documentation](https://docs.aws.amazon.com/glue/)
- [PRAW Documentation](https://praw.readthedocs.io/)
- [Reddit API](https://www.reddit.com/dev/api/)

## 🙏 Acknowledgments

- Astronomer for the Airflow platform
- Reddit for the API access
- AWS for cloud infrastructure
- Open source community
