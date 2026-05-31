from sqlalchemy import create_engine
from dotenv import load_dotenv
import os
import pandas as pd

load_dotenv(".env")

def db_connection(host, port, database):
    url = f"jdbc:postgresql://{host}:{port}/{database}"
    return url