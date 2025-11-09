import s3fs
from utils.constants import AWS_ACCESS_KEY, AWS_SECRET_KEY

def connect_to_s3():
    try:
        s3 = s3fs.S3FileSystem(anon=False,
                                key=AWS_ACCESS_KEY,
                                secret=AWS_SECRET_KEY)
        return s3
    except Exception as e:
        print(f"Error connecting to S3: {e}")
        system.exit(1)

def create_s3_bucket_if_not_exists(s3, bucket_name):
    try:
        if not s3.exists(bucket_name):
            s3.mkdir(bucket_name)
            print(f"Bucket {bucket_name} created.")
        else:
            print(f"Bucket {bucket_name} already exists.")
    except Exception as e:
        print(f"Error creating bucket: {e}")
        system.exit(1)


def upload_file_to_s3(s3, bucket_name, file_path, object_name):
    try:
        s3.put(file_path, f"{bucket_name}/raw/{object_name}")
        print(f"File {file_path} uploaded to {bucket_name}/raw/{object_name}.")
    except Exception as e:
        print(f"Error uploading file: {e}")
        system.exit(1)
        