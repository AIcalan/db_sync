import csv
import json
import os
from decimal import Decimal, InvalidOperation
from pathlib import Path
from urllib.parse import quote_plus
import argparse
import psycopg
from dotenv import load_dotenv
from psycopg import sql

# Load environment variables from .env file
load_dotenv()

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
def get_db_conninfo() -> str:
    """Builds a safe PostgreSQL connection URI from .env variables."""
    if url := os.getenv("DATABASE_URL"):
        return url

    user = os.getenv("DB_USERNAME")
    raw_password =  os.getenv("DB_PASSWORD") 
    password = quote_plus(raw_password)
    host =  os.getenv("DB_HOST") or "localhost"
    port = os.getenv("DB_PORT") or "5432"
    dbname = os.getenv("DB_NAME") 

    return f"postgresql://{user}:{password}@{host}:{port}/{dbname}"


DB_CONNINFO = get_db_conninfo()

# Tables for  3 apps (users, tracker, trips) ordered by Foreign Key dependencies
MODEL_TABLES = [
    # 1. Users app
    "users_customuser",
    "users_usercruisepreference",
    # 2. Tracker app
    "tracker_cruiseline",
    "tracker_ship",
    "tracker_port",
    "tracker_sailing",
    "tracker_sailing_ports",       # M2M join table
    "tracker_itineraryday",
    "tracker_itineraryday_ports",  # M2M join table
    "tracker_fare",
    # 3. Trips app
    "trips_fare_observation",
    # 4. Users app (child tables referencing tracker)
    "users_booking",
    "users_pricealert",
]

EXPORT_DIR = Path("./exported_csv")
CLEANSED_DIR = Path("./cleansed_csv")

# ---------------------------------------------------------------------------
# 1. Truncate ONLY the Three Model Apps' Tables
# ---------------------------------------------------------------------------
def truncate_model_tables(
    conninfo: str = DB_CONNINFO,
    tables: list[str] = MODEL_TABLES,
):
    """
    Truncates all specified model tables in a single atomic PostgreSQL command
    and resets their auto-increment ID sequences.
    """
    with psycopg.connect(conninfo) as conn:
        with conn.cursor() as cur:
            # Verify which tables actually exist in the public schema first
            cur.execute("""
                SELECT table_name
                FROM information_schema.tables
                WHERE table_schema = 'public'
            """)
            existing_tables = {row[0] for row in cur.fetchall()}

            valid_tables = [t for t in tables if t in existing_tables]
            missing_tables = [t for t in tables if t not in existing_tables]

            if missing_tables:
                print(f"[WARN] Skipping non-existent tables: {missing_tables}")

            if not valid_tables:
                print("[ERROR] None of the specified tables were found in the database.")
                return

            # Truncate all valid tables together in one atomic query
            query = sql.SQL("TRUNCATE TABLE {} RESTART IDENTITY CASCADE").format(
                sql.SQL(", ").join(map(sql.Identifier, valid_tables))
            )
            cur.execute(query)
        conn.commit()
    print(f"[DONE] Truncated {len(valid_tables)} tables successfully.")




# ---------------------------------------------------------------------------
# 2. Export Data to CSV (Using PostgreSQL COPY)
# ---------------------------------------------------------------------------
def export_tables_to_csv(
    conninfo: str = DB_CONNINFO,
    output_dir: Path = EXPORT_DIR,
    tables: list[str] = MODEL_TABLES,
):
    """Exports each model table to a CSV file with headers using psycopg 3 COPY."""
    output_dir.mkdir(parents=True, exist_ok=True)

    with psycopg.connect(conninfo) as conn:
        with conn.cursor() as cur:
            for table in tables:
                file_path = output_dir / f"{table}.csv"
                query = sql.SQL("COPY {} TO STDOUT WITH (FORMAT CSV, HEADER TRUE, NULL '\\N')"
                    ).format(sql.Identifier(table))
                
                with open(file_path, "wb") as f:
                    with cur.copy(query) as copy:
                        for data in copy:
                            f.write(data)
                print(f"[EXPORT] {table} -> {file_path}")

# ---------------------------------------------------------------------------
# 3. Data Cleansing Function (Preserving Exact CSV Columns & Format)
# ---------------------------------------------------------------------------
def cleanse_csv_files(
    input_dir: Path = EXPORT_DIR,
    output_dir: Path = CLEANSED_DIR,
    tables: list[str] = MODEL_TABLES,
):
    """
    Cleanses each exported CSV file while preserving exact headers and formatting:
    - Trims leading/trailing whitespace from all string cells.
    - Normalizes empty/null placeholders ('NULL', 'None', 'nan') to '' (Postgres CSV NULL).
    - Deduplicates rows based on primary key ('id' or 'slug') or full row.
    - Standardizes currency codes to uppercase (e.g., 'gbp' -> 'GBP').
    - Validates numeric/decimal fields and JSON fields without altering column layout.
    """
    output_dir.mkdir(parents=True, exist_ok=True)

    numeric_cols = {
        "current_price", "current_price_per_night", "historical_low",
        "historical_median", "price", "price_per_night", "target_min",
        "target_max", "total_amount", "target_price", "last_notified_price",
        "length_metres", "beam_metres", "space_ratio", "sea_day_percentage",
    }
    json_cols = {"regions"}
    currency_cols = {"currency"}
    null_tokens = {"null", "none", "nan", "n/a", "\\n"}

    for table in tables:
        src_path = input_dir / f"{table}.csv"
        dst_path = output_dir / f"{table}.csv"

        if not src_path.exists():
            print(f"[SKIP] {src_path} not found.")
            continue

        seen_keys = set()
        cleaned_rows = []

        with open(src_path, "r", encoding="utf-8", newline="") as infile:
            reader = csv.DictReader(infile)
            fieldnames = reader.fieldnames
            if not fieldnames:
                continue

            pk_col = "id" if "id" in fieldnames else ("slug" if "slug" in fieldnames else None)

            for row in reader:
                cleaned_row = {}
                for col in fieldnames:
                    val = row[col]

                    if val == r"\N":
                        cleaned_row[col] = r"\N"
                        continue

                    if isinstance(val, str):
                        val = val.strip()

                    if val.lower() in {"null", "none", "nan", "n/a"}:
                        cleaned_row[col] = r"\N"
                        continue

                    if val == "":
                        cleaned_row[col] = ""
                        continue

                    if col in currency_cols:
                        val = val.upper()
                    elif col in numeric_cols:
                        try:
                            num = Decimal(val.replace(",", ""))
                            val = str(num)
                        except InvalidOperation:
                            val = ""
                    elif col in json_cols:
                        try:
                            parsed = json.loads(val)
                            val = json.dumps(parsed, separators=(",", ":"))
                        except json.JSONDecodeError:
                            val = "[]"

                    cleaned_row[col] = val

                dedup_key = cleaned_row[pk_col] if pk_col else tuple(cleaned_row.items())
                if dedup_key in seen_keys:
                    continue
                seen_keys.add(dedup_key)

                cleaned_rows.append(cleaned_row)

        with open(dst_path, "w", encoding="utf-8", newline="") as outfile:
            writer = csv.DictWriter(outfile, fieldnames=fieldnames, lineterminator="\n")
            writer.writeheader()
            writer.writerows(cleaned_rows)

        print(f"[CLEANSE] {src_path} -> {dst_path} ({len(cleaned_rows)} rows)")

# ---------------------------------------------------------------------------
# 4. Import CSV Back into PostgreSQL (Using PostgreSQL COPY + Sequence Reset)
# ---------------------------------------------------------------------------
def import_csv_to_tables(
    conninfo: str = DB_CONNINFO,
    input_dir: Path = CLEANSED_DIR,
    tables: list[str] = MODEL_TABLES,
    truncate_first: bool = True,
):
    """
    Imports cleansed CSV files back into PostgreSQL tables in dependency order.
    """
    if truncate_first:
        truncate_model_tables(conninfo=conninfo, tables=tables)

    with psycopg.connect(conninfo) as conn:
        with conn.cursor() as cur:
            for table in tables:
                file_path = input_dir / f"{table}.csv"
                if not file_path.exists():
                    print(f"[SKIP] {file_path} does not exist.")
                    continue

                with open(file_path, "r", encoding="utf-8", newline="") as f:
                    reader = csv.reader(f)
                    headers = next(reader, None)

                if not headers:
                    continue

                copy_query = sql.SQL(
                    "COPY {} ({}) FROM STDIN WITH (FORMAT CSV, HEADER TRUE, NULL '\\N')"
                ).format(
                    sql.Identifier(table),
                    sql.SQL(", ").join(map(sql.Identifier, headers)),
                )


                with open(file_path, "rb") as f:
                    with cur.copy(copy_query) as copy:
                        while chunk := f.read(65536):
                            copy.write(chunk)

                # Reset auto-increment ID sequence after explicit ID import
                if "id" in headers:
                    cur.execute(
                        sql.SQL("""
                            SELECT setval(
                                pg_get_serial_sequence(%s, 'id'),
                                COALESCE((SELECT MAX(id) FROM {}), 1),
                                (SELECT COUNT(*) > 0 FROM {})
                            )
                        """).format(sql.Identifier(table), sql.Identifier(table)),
                        [table],
                    )

                print(f"[IMPORT] {file_path} -> {table}")

        conn.commit()
    print("[DONE] All model tables imported successfully.")

# ---------------------------------------------------------------------------
# Entrypoint


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="PostgreSQL CSV Export, Cleanse, Truncate & Import")
    parser.add_argument(
        "action",
        choices=["export", "cleanse", "import", "truncate", "all"],
        help="Action to perform",
    )
    args = parser.parse_args()

    if args.action == "export":
        export_tables_to_csv()
    elif args.action == "cleanse":
        cleanse_csv_files()
    elif args.action == "import":
        import_csv_to_tables(truncate_first=True)
    elif args.action == "truncate":
        truncate_model_tables()
    elif args.action == "all":
        export_tables_to_csv()
        cleanse_csv_files()
        import_csv_to_tables(truncate_first=True)

# • python db_sync_and_cleanse.py truncate (only clears the 3 model apps' tables)
# • python db_sync_and_cleanse.py export (exports database tables to exported_csv/)
# • python db_sync_and_cleanse.py all (runs export, cleanse, truncate, and import in order)
