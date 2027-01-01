import os

import boto3
from dotenv import load_dotenv


def get_database_settings():
    """Load Supabase connection parameters from the environment for psycopg."""
    load_dotenv()

    return {
        "connect_timeout": 30,
        "user": os.environ["SB_DATABASE_USERNAME"],
        "password": os.environ["SB_DATABASE_PASSWORD"],
        "host": os.environ["SB_DATABASE_HOST"],
        "dbname": os.environ["SB_DATABASE_NAME"],
        "port": int(os.environ["SB_DATABASE_PORT"]),
    }


def get_source_session():
    """Create an AWS session using SOURCE_AWS_PROFILE and AWS_REGION."""
    load_dotenv()

    return boto3.Session(
        profile_name=os.environ["SOURCE_AWS_PROFILE"],
        region_name=os.environ["AWS_REGION"],
    )


def get_target_session():
    """Create an AWS session using AWS_PROFILE and AWS_REGION for the destination."""
    load_dotenv()

    return boto3.Session(
        profile_name=os.environ["AWS_PROFILE"], region_name=os.environ["AWS_REGION"]
    )
