import os
import boto3
import psycopg
import pandas as pd
from dotenv import load_dotenv

def get_database_settings():
  load_dotenv()
  
  return {
    "user": os.environ["SB_DATABASE_USERNAME"],
    "password": os.environ["SB_DATABASE_PASSWORD"],
    "host": os.environ["SB_DATABASE_HOST"],
    "dbname": os.environ["SB_DATABASE_NAME"],
    "port": int(os.environ["SB_DATABASE_PORT"]),
  }

def get_source_session():
  load_dotenv()

  return boto3.Session(
    profile_name=os.environ['SOURCE_AWS_PROFILE'],
    region_name=os.environ['AWS_REGION']
  )


def get_target_session():
  load_dotenv()

  return boto3.Session(
    profile_name=os.environ['AWS_PROFILE'],
    region_name=os.environ['AWS_REGION']
  )
