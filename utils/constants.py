import configparser
import os

config = configparser.ConfigParser()
config.read(os.path.join(os.path.dirname(__file__), '../config/config.conf'))

CLIENT_ID = config.get('api_keys', 'reddit_client_id')
CLIENT_SECRET = config.get('api_keys', 'reddit_client_secret')

DATABASE_HOST = config.get('database', 'host')
DATABASE_USER = config.get('database', 'user')
DATABASE_PASSWORD = config.get('database', 'password')
DATABASE_NAME = config.get('database', 'db_name')
DATABASE_PORT = config.get('database', 'port')

INPUT_PATH = config.get('file_paths', 'input_path')
OUTPUT_PATH = config.get('file_paths', 'output_path')

AWS_ACCESS_KEY = config.get('aws', 'access_key_id')
AWS_SECRET_KEY = config.get('aws', 'secret_access_key')
AWS_S3_BUCKET = config.get('aws', 's3_bucket_name')
AWS_REGION = config.get('aws', 'region')
