import os
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp
from pyspark.sql.types import IntegerType, StringType, StructField, StructType


def env(name: str, default: str | None = None) -> str:
    value = os.getenv(name, default)
    if value is None or value == "":
        raise ValueError(f"Missing required environment variable: {name}")
    return value


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("csv-users-to-postgres")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def read_users_csv(spark: SparkSession, csv_path: str):
    schema = StructType(
        [
            StructField("user_id", IntegerType(), nullable=False),
            StructField("name", StringType(), nullable=False),
            StructField("address", StringType(), nullable=True),
            StructField("phone_number", StringType(), nullable=True),
        ]
    )

    return (
        spark.read.option("header", "true")
        .option("mode", "FAILFAST")
        .schema(schema)
        .csv(csv_path)
        .withColumn("loaded_at", current_timestamp())
    )


def write_to_postgres(users_df, write_mode: str) -> None:
    host = env("POSTGRES_HOST", "localhost")
    port = env("POSTGRES_PORT", "5432")
    database = env("POSTGRES_DB", "userdb")
    schema = env("POSTGRES_SCHEMA", "public")
    table = env("POSTGRES_TABLE", "users")
    username = env("POSTGRES_USER", "postgres")
    password = env("POSTGRES_PASSWORD", "postgres")

    jdbc_url = f"jdbc:postgresql://{host}:{port}/{database}"
    target_table = f"{schema}.{table}"

    (
        users_df.write.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", target_table)
        .option("user", username)
        .option("password", password)
        .option("driver", "org.postgresql.Driver")
        .mode(write_mode)
        .save()
    )


def main() -> None:
    project_root = Path(__file__).resolve().parents[1]
    load_dotenv(project_root / ".env")

    csv_path = env("CSV_PATH", str(project_root / "data" / "users.csv"))
    if not Path(csv_path).is_absolute():
        csv_path = str(project_root / csv_path)

    write_mode = env("WRITE_MODE", "append")

    spark = build_spark()
    try:
        users_df = read_users_csv(spark, csv_path)
        print(f"Read {users_df.count()} rows from {csv_path}")

        write_to_postgres(users_df, write_mode)
        print(f"Loaded users into Postgres using write mode: {write_mode}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
