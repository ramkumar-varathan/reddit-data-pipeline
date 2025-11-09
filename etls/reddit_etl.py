import praw
import pandas as pd
import numpy as np
import sys

def connect_to_reddit(client_id, client_secret, user_agent):
    try:
        reddit = praw.Reddit(client_id=client_id,
                            client_secret=client_secret,
                            user_agent=user_agent)
        print("Connected to Reddit API successfully")
        return reddit
    except Exception as e:
        print(f"Error connecting to Reddit API: {e}")
        sys.exit(1)

def extract_posts(reddit_instance, subreddit_name, time_filter='day', limit=100):
    subreddit = reddit_instance.subreddit(subreddit_name)
    posts = []
    try:
        for post in subreddit.top(time_filter=time_filter, limit=limit):
            post_dict = {
                'id': post.id,
                'title': post.title,
                'score': post.score,
                'num_comments': post.num_comments,
                'created_utc': post.created_utc,
                'url': post.url,
                'author': post.author.name if post.author else None,
                'over_18': post.over_18,
                'stickied': post.stickied
            }
            posts.append(post_dict)
        print(f"Extracted {len(posts)} posts from r/{subreddit_name}")
    except Exception as e:
        print(f"Error extracting posts: {e}")
    return posts

def transform_posts(posts):
    try:
        # Convert list of post dictionaries to DataFrame
        posts_df = pd.DataFrame(posts)
        if posts_df.empty:
            print("No posts to transform")
            return posts_df

        transformed_df = posts_df[['id', 'title', 'score', 'num_comments', 'created_utc', 'url', 'author', 'over_18', 'stickied']]
        transformed_df.rename(columns={
            'id': 'post_id',
            'title': 'post_title',
            'score': 'post_score',
            'num_comments': 'comment_count',
            'created_utc': 'creation_time',
            'author': 'post_author',
            'stickied': 'is_stickied',
            'url': 'post_url'
        }, inplace=True)

        transformed_df['creation_time'] = pd.to_datetime(transformed_df['creation_time'], unit='s')
        transformed_df['post_author'] = transformed_df['post_author'].astype(str)
        transformed_df['over_18'] = np.where(transformed_df['over_18'] == True, True, False)
        print("Transformed posts data")
        return transformed_df
    except Exception as e:
        print(f"Error transforming posts data: {e}")
        sys.exit(1)

def load_to_csv(posts_df, file_path):
    try:
        posts_df.to_csv(file_path, index=False)
        print(f"Loaded posts data to {file_path}")
        return True
    except Exception as e:
        print(f"Error loading posts data to CSV: {e}")
        return False
