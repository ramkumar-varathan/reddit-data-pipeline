from etls.reddit_etl import connect_to_reddit, extract_posts, transform_posts, load_to_csv
from utils.constants import CLIENT_ID, CLIENT_SECRET, OUTPUT_PATH
import pandas as pd
import sys
import os

def extract_reddit_data_pipeline(filename, subreddit, time_filter, limit):
    # connect to reddit api
    reddit_instance = connect_to_reddit(CLIENT_ID, CLIENT_SECRET, "RedditDataPipeline/0.1 by DataEngineer")
    # extraction reddit posts
    posts = extract_posts(reddit_instance, subreddit, time_filter, limit)
    # transformation of reddit posts
    transformed_posts_df = transform_posts(posts)
    if transformed_posts_df.empty:
        print("No data to load after transformation.")
        sys.exit(1)
    # loading data to csv file
    file_path = f"{OUTPUT_PATH}/{filename}.csv"
    is_loaded = load_to_csv(transformed_posts_df, file_path)
    # return file path if loaded successfully
    if is_loaded:
        print(f"ETL pipeline for Reddit data completed successfully. File saved at {file_path}")
        return file_path
    else:
        print("ETL pipeline for Reddit data failed during loading step.")
        sys.exit(1)