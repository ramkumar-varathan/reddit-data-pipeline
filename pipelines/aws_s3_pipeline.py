from utils.constants import AWS_S3_BUCKET
from etls.aws_s3_etl import connect_to_s3, create_s3_bucket_if_not_exists, upload_file_to_s3

def upload_to_s3_pipeline(ti):
    file_path = ti.xcom_pull(task_ids='extract_reddit_data', key='return_value')
    # connect to s3
    s3 = connect_to_s3()
    # create a bucket if not exists
    create_s3_bucket_if_not_exists(s3, AWS_S3_BUCKET)
    # upload the file to s3
    upload_file_to_s3(s3, AWS_S3_BUCKET, file_path, file_path.split('/')[-1])