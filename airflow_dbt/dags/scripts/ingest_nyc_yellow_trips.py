import os
import requests
import io
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog import load_catalog
from datetime import datetime

from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, IntegerType, StringType


def ingest_to_nessie_iceberg(execution_date: str):
    # Screts and Configurations (In production, use Airflow Variables or Connections)
    catalog = load_catalog(
        "rest",
        **{
            "uri": "http://catalog.data-platform:19120/iceberg/main/",
            "s3.endpoint": "http://storage.data-platform:9000",
            "s3.access-key-id": "admin",
            "s3.secret-access-key": "password",
            "s3.path-style-access": "true",
            "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
            "warehouse": "s3://warehouse",
            "rest.authorization-url": "http://catalog.data-platform:19120/iceberg/main/"
        }
    )

    dt = datetime.strptime(execution_date, '%Y-%m-%d')
    url = f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{dt.strftime('%Y-%m')}.parquet"
    
    print(f"Downloading {url}...")
    response = requests.get(url)
    response.raise_for_status()
    
    # pyarrow table
    table = pa.parquet.read_table(io.BytesIO(response.content))

    # iceberg schema.table
    identifier = "nyc_taxi.raw_yellow_trips"
    
    try:
        iceberg_table = catalog.load_table(identifier)
    except Exception:
        # Create table if it doesn't exist
        print(f"Creating table {identifier}...")
        catalog.create_namespace_if_not_exists("nyc_taxi")
        iceberg_table = catalog.create_table(
            identifier=identifier,
            schema=table.schema,
        )

    print(f"Appending data to {identifier} via Nessie...")
    iceberg_table.append(table)
    
    print("Ingestion successful.")

if __name__ == "__main__":
    ingest_to_nessie_iceberg("2025-01-01")