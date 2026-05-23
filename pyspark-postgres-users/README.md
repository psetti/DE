# PySpark CSV to Postgres

Simple starter project that reads user information from a CSV file with PySpark and loads it into a Postgres table.

## Project Structure

```text
pyspark-postgres-users/
  data/users.csv
  sql/create_users_table.sql
  src/load_users_to_postgres.py
  .env.example
  docker-compose.yml
  requirements.txt
```

## CSV Format

The input CSV is expected to have these columns:

```text
user_id,name,address,phone_number
```

Example data is available at `data/users.csv`.

## Start Postgres Locally

If you do not already have Postgres running, start one with Docker:

```bash
docker compose up -d
```

Then create the target table:

```bash
docker exec -i pyspark_users_postgres psql -U postgres -d userdb < sql/create_users_table.sql
```

## Set Up Python

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Configure Environment

Copy the example environment file:

```bash
cp .env.example .env
```

Update `.env` if your database settings are different.

## Run The Load

The Postgres JDBC driver is passed to Spark with `--packages`:

```bash
spark-submit \
  --packages org.postgresql:postgresql:42.7.4 \
  src/load_users_to_postgres.py
```

By default, the script reads `data/users.csv` and appends rows into `public.users`.

## Common Options

Use a different CSV path:

```bash
CSV_PATH=/path/to/users.csv spark-submit \
  --packages org.postgresql:postgresql:42.7.4 \
  src/load_users_to_postgres.py
```

Overwrite the table data instead of appending:

```bash
WRITE_MODE=overwrite spark-submit \
  --packages org.postgresql:postgresql:42.7.4 \
  src/load_users_to_postgres.py
```

