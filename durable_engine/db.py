"""Database connection settings."""

import os

import psycopg

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://durable:durable@localhost:5433/durable")


def connect() -> psycopg.Connection:
    # autocommit=True: nothing is grouped by accident. Code that needs several
    # statements to succeed or fail together opens `with conn.transaction():`.
    return psycopg.connect(DATABASE_URL, autocommit=True)
