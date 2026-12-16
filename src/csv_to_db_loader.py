#######################################################################
# Script Name   : csv_to_db_loader.py
# Objective     : Load daily hospital specialty-pharmacy order CSV feeds into
#                 PostgreSQL. Each file passes a validation gate (size and
#                 columns), is cleaned with pandas, loaded idempotently into
#                 pharma_clean_orders, recorded in csv_load_audit, and then
#                 archived. Bad files are diverted to data/rejected/.
# Created By    : Nikhilesh
# Created Date  : 16-12-26
# Modified Date : NIL
# Modified By   : NIL
#
# Comments:
#   1. config/settings.ini  - [database] host, port, dbname, user, password
#                             [paths] incoming_dir, archive_dir, rejected_dir,
#                                     sql_init_file, log_file
#                             [validation] min_file_size_kb
#   2. sql/create_order_tables.sql - creates pharma_clean_orders and csv_load_audit
#   3. data/incoming/*.csv         - the order feeds to process
#   No command-line arguments are needed. Run with:
#   python src/csv_to_db_loader.py
#######################################################################

# Pseudocode:
#
#   Step 1 : Read settings.ini, create the logs/archive/rejected folders and
#            start logging (file name = script name + date).
#   Step 2 : Connect to PostgreSQL (SQLAlchemy engine).
#   Step 3 : Run create_order_tables.sql in a transaction (tables ready).
#   Step 4 : For each CSV in data/incoming (sorted):
#            4a. File size gate: below the minimum KB -> REJECTED.
#            4b. Schema gate: all 9 required columns present, else REJECTED.
#            A rejected file is moved to data/rejected/, logged as a
#            WARNING and recorded in csv_load_audit. Go on to the next file.
#   Step 5 : Cleanse the file with pandas:
#            trim + UPPERCASE text, drop rows missing order_id/drug_code,
#            default blank rebate to 0.00, cast types, parse mixed dates,
#            drop duplicate order_id (keep last), compute net_amount,
#            rename status -> order_status.
#   Step 6 : In ONE transaction: delete existing rows with the same order_id,
#            append the cleaned rows, insert a SUCCESS row in csv_load_audit.
#   Step 7 : Move the loaded file to data/archive/.
#            Any error in steps 5-6 -> file goes to data/rejected/ and the
#            pipeline carries on with the next file.
#   Step 8 : End. The log file holds the full record of the run.


# =====================================================================
# IMPORTS
# =====================================================================
import configparser
import logging
import shutil
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd
from sqlalchemy import Engine, bindparam, create_engine, text

# =====================================================================
# PROJECT PATHS AND CONSTANTS
# =====================================================================
# The project folder (one level above src)
PROJECT_ROOT = Path(__file__).resolve().parents[1]
CONFIG_FILE = PROJECT_ROOT / "config" / "settings.ini"

# The 9 columns every incoming file must contain
REQUIRED_COLUMNS = [
    "order_id", "hcp_name", "territory", "drug_code", "vials_qty",
    "unit_price", "rebate_pct", "order_date", "status",
]

# Columns of pharma_clean_orders, in table order (loaded_at is filled by the database)
FINAL_COLUMNS = [
    "order_id", "hcp_name", "territory", "drug_code", "vials_qty",
    "unit_price", "rebate_pct", "net_amount", "order_date", "order_status",
]

# SQL statements that take values as bind parameters (never f-strings)
AUDIT_INSERT_SQL = text(
    "INSERT INTO csv_load_audit "
    "(file_name, file_size_kb, status, rows_read, rows_loaded, remarks) "
    "VALUES (:file_name, :file_size_kb, :status, :rows_read, :rows_loaded, :remarks)"
)
DELETE_ORDERS_SQL = text(
    "DELETE FROM pharma_clean_orders WHERE order_id IN :order_ids"
).bindparams(bindparam("order_ids", expanding=True))


# =====================================================================
# PART A : Reads database, path and validation settings from settings.ini
# =====================================================================
def load_config() -> configparser.ConfigParser:
    """Read settings.ini and fail clearly if it is missing."""
    config = configparser.ConfigParser()
    if not config.read(CONFIG_FILE, encoding="utf-8"):
        raise FileNotFoundError(f"Config file not found: {CONFIG_FILE}")
    return config


# =====================================================================
# PART A : Creates the logs, archive and rejected folders if missing
# =====================================================================
def create_directories(config: configparser.ConfigParser) -> None:
    """Make sure the logs/, data/archive/ and data/rejected/ folders exist."""
    paths = config["paths"]
    folders = [
        (PROJECT_ROOT / paths["log_file"]).parent,
        PROJECT_ROOT / paths["archive_dir"],
        PROJECT_ROOT / paths["rejected_dir"],
    ]
    for folder in folders:
        folder.mkdir(parents=True, exist_ok=True)


# =====================================================================
# PART A : Sends log messages to both the terminal and the log file
# =====================================================================
def setup_logging(log_file: Path) -> None:
    """Configure logging to stdout and to the log file."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler(log_file, encoding="utf-8"),
        ],
    )


# =====================================================================
# PART A : Builds the connection URL, creates the engine and tests it
# =====================================================================
def create_db_engine(config: configparser.ConfigParser) -> Engine:
    """Build the engine and check that the database is reachable."""
    db = config["database"]
    url = (
        f"postgresql+psycopg2://{db['user']}:{db['password']}"
        f"@{db['host']}:{db['port']}/{db['dbname']}"
    )
    try:
        engine = create_engine(url)
        with engine.connect():
            logging.info("Connected to database: %s", db["dbname"])
    except Exception:
        logging.exception("Could not connect to the database")
        raise
    return engine


# =====================================================================
# PART A : Runs create_order_tables.sql inside one transaction so the
#          target and audit tables exist before any file is loaded
# =====================================================================
def init_schema(engine: Engine, sql_file_path: Path) -> None:
    """Create pharma_clean_orders and csv_load_audit if they do not exist."""
    if not sql_file_path.exists():
        raise FileNotFoundError(f"SQL file not found: {sql_file_path}")
    sql_script = sql_file_path.read_text(encoding="utf-8")
    with engine.begin() as conn:
        conn.exec_driver_sql(sql_script)
    logging.info("Successfully executed SQL script: %s", sql_file_path.name)


# =====================================================================
# PART B : Inserts one csv_load_audit row on an existing connection, so it
#          can share a transaction with other statements
# =====================================================================
def insert_audit(
    conn,
    file_name: str,
    file_size_kb: float,
    status: str,
    rows_read: int,
    rows_loaded: int,
    remarks: str,
) -> None:
    """Insert one audit record using bind parameters."""
    conn.execute(
        AUDIT_INSERT_SQL,
        {
            "file_name": file_name,
            "file_size_kb": file_size_kb,
            "status": status,
            "rows_read": rows_read,
            "rows_loaded": rows_loaded,
            "remarks": remarks,
        },
    )


# =====================================================================
# PART B : Writes one audit row in its own transaction (used for
#          rejected files)
# =====================================================================
def write_audit(
    engine: Engine,
    file_name: str,
    file_size_kb: float,
    status: str,
    rows_read: int,
    rows_loaded: int,
    remarks: str,
) -> None:
    """Insert one audit record describing what happened to a file."""
    with engine.begin() as conn:
        insert_audit(conn, file_name, file_size_kb, status, rows_read, rows_loaded, remarks)
    logging.info("Audit record written: %s | %s", file_name, status)


# =====================================================================
# PART B : Moves a file into another folder with shutil.move().
#          If the same name is already there, a timestamp is added so
#          nothing is overwritten and the move never fails
# =====================================================================
def move_file(file_path: Path, target_dir: Path) -> Path:
    """Move file_path into target_dir and return the new location."""
    target = target_dir / file_path.name
    if target.exists():
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        target = target_dir / f"{file_path.stem}_{stamp}{file_path.suffix}"
    return Path(shutil.move(str(file_path), str(target)))


# =====================================================================
# PART B : Diverts a failed file to data/rejected/, logs a WARNING and
#          writes a REJECTED audit record
# =====================================================================
def reject_file(
    engine: Engine,
    file_path: Path,
    file_size_kb: float,
    rejected_dir: Path,
    remarks: str,
) -> None:
    """Handle a file that failed a validation gate."""
    move_file(file_path, rejected_dir)
    logging.warning(
        "REJECTED %s (%s KB): %s. Moved to data/rejected/", file_path.name, file_size_kb, remarks
    )
    write_audit(engine, file_path.name, file_size_kb, "REJECTED", 0, 0, remarks)


# =====================================================================
# PART B : The validation gate. Returns True if the file may continue,
#          False if it was rejected.
#          Gate 1 = file size, Gate 2 = required columns (header only)
# =====================================================================
def validate_file(
    engine: Engine,
    file_path: Path,
    file_size_kb: float,
    min_file_size_kb: float,
    rejected_dir: Path,
) -> bool:
    """Run the size gate and the schema gate on one CSV file."""
    # Gate 1 : file size
    if file_size_kb < min_file_size_kb:
        reject_file(
            engine, file_path, file_size_kb, rejected_dir,
            "File size below minimum KB threshold",
        )
        return False

    # Gate 2 : required columns (nrows=0 reads the header line only)
    try:
        header = pd.read_csv(file_path, nrows=0).columns.tolist()
    except Exception as exc:
        reject_file(
            engine, file_path, file_size_kb, rejected_dir,
            f"File could not be read as CSV: {exc}",
        )
        return False

    missing = [column for column in REQUIRED_COLUMNS if column not in header]
    if missing:
        reject_file(
            engine, file_path, file_size_kb, rejected_dir,
            f"Missing required columns: {', '.join(missing)}",
        )
        return False

    return True


# =====================================================================
# PART C : Reads one validated CSV into pandas and cleans it step by step.
#          Returns the cleaned DataFrame and rows_read (needed for the audit)
# =====================================================================
def cleanse_orders(file_path: Path) -> tuple[pd.DataFrame, int]:
    """Apply the cleansing, transformation and deduplication rules."""
    df = pd.read_csv(file_path)

    # 1. Initial audit metric
    rows_read = len(df)
    logging.info("Rows read from %s: %d", file_path.name, rows_read)

    # 2. String normalization: trim, UPPERCASE, empty string -> missing
    string_columns = ["order_id", "hcp_name", "territory", "drug_code", "status"]
    for column in string_columns:
        df[column] = df[column].astype("string").str.strip().str.upper().replace("", pd.NA)

    # 3. Mandatory fields: drop rows with no order_id or drug_code
    before = len(df)
    df = df.dropna(subset=["order_id", "drug_code"])
    logging.info("Rows dropped (missing order_id or drug_code): %d", before - len(df))

    # 4. Type casting and defaulting
    df["rebate_pct"] = pd.to_numeric(df["rebate_pct"]).fillna(0.00).astype(float)
    df["vials_qty"] = pd.to_numeric(df["vials_qty"]).astype(int)
    df["unit_price"] = pd.to_numeric(df["unit_price"]).astype(float)

    # 5. Mixed date formats -> proper calendar dates (YYYY-MM-DD)
    #    ISO dates (2026-12-01) are read year-first. dayfirst=True on them would
    #    wrongly flip month and day, so only the other formats (03/12/2026) get dayfirst.
    raw_dates = df["order_date"].astype("string").str.strip()
    is_iso = raw_dates.str.match(r"^\d{4}-\d{2}-\d{2}$", na=False)
    iso_dates = pd.to_datetime(raw_dates[is_iso], format="ISO8601")
    other_dates = pd.to_datetime(raw_dates[~is_iso], format="mixed", dayfirst=True)
    df["order_date"] = pd.concat([iso_dates, other_dates]).sort_index().dt.date

    # 6. Primary key deduplication: keep the latest entry for each order_id
    before = len(df)
    df = df.drop_duplicates(subset=["order_id"], keep="last")
    logging.info("Duplicate rows removed (same order_id): %d", before - len(df))

    # 7. Business calculation and column mapping
    df["net_amount"] = (
        df["vials_qty"] * df["unit_price"] * (1 - df["rebate_pct"] / 100.0)
    ).round(2)
    df = df.rename(columns={"status": "order_status"})

    # Keep only the table's columns, in table order
    df = df[FINAL_COLUMNS].reset_index(drop=True)

    logging.info(
        "Cleansing completed for %s: %d row(s) read, %d row(s) ready to load",
        file_path.name, rows_read, len(df),
    )
    return df, rows_read


# =====================================================================
# PART D : Idempotent load. In ONE transaction it deletes any existing
#          rows with the same order_id, appends the cleaned rows and
#          writes the SUCCESS audit row. If anything fails, nothing is saved.
# =====================================================================
def load_orders(
    engine: Engine,
    df: pd.DataFrame,
    file_name: str,
    file_size_kb: float,
    rows_read: int,
) -> int:
    """Load the cleaned DataFrame and return the number of rows loaded."""
    order_ids = df["order_id"].tolist()
    with engine.begin() as conn:
        conn.execute(DELETE_ORDERS_SQL, {"order_ids": order_ids})
        df.to_sql(name="pharma_clean_orders", con=conn, if_exists="append", index=False)
        insert_audit(
            conn, file_name, file_size_kb, "SUCCESS", rows_read, len(df),
            "Loaded successfully after cleansing and deduplication",
        )
    logging.info("Audit record written: %s | SUCCESS", file_name)
    return len(df)


# =====================================================================
# PART D : Cleans and loads one validated file, then archives it.
#          Any error moves the file to data/rejected/ and the pipeline
#          carries on with the next file.
# =====================================================================
def process_file(
    engine: Engine,
    file_path: Path,
    file_size_kb: float,
    archive_dir: Path,
    rejected_dir: Path,
) -> None:
    """Run cleansing, loading and archiving for one file."""
    try:
        # PART C : cleansing
        logging.info("step_5: Cleansing %s started", file_path.name)
        df, rows_read = cleanse_orders(file_path)
        logging.info("step_5: Cleansing completed successfully.")
        logging.info("Cleaned data preview:\n%s", df.to_string(index=False))

        # PART D : idempotent load and audit
        logging.info("step_6: Loading %d row(s) into pharma_clean_orders started", len(df))
        rows_loaded = load_orders(engine, df, file_path.name, file_size_kb, rows_read)
        logging.info("step_6: Load completed successfully - %d row(s) loaded.", rows_loaded)
    except Exception as exc:
        logging.exception("Processing failed for %s", file_path.name)
        reject_file(engine, file_path, file_size_kb, rejected_dir, f"Processing error: {exc}")
        return

    # PART D : archive the loaded file
    logging.info("step_7: Archiving %s started", file_path.name)
    try:
        move_file(file_path, archive_dir)
        logging.info("step_7: Moved %s to data/archive/ - completed successfully.", file_path.name)
    except Exception:
        logging.exception(
            "Could not archive %s. It stays in data/incoming/ and can be re-run safely",
            file_path.name,
        )


# =====================================================================
# MAIN : Runs Part A, B, C and D in order
# =====================================================================
def main() -> None:
    # PART A : configuration, folders and logging
    config = load_config()
    create_directories(config)

    # Log file name = script name + today's date, e.g. csv_to_db_loader_20261216.log
    log_dir = (PROJECT_ROOT / config["paths"]["log_file"]).parent
    log_file = log_dir / f"{Path(__file__).stem}_{datetime.now().strftime('%Y%m%d')}.log"
    setup_logging(log_file)

    logging.info(
        "csv_to_db_loader.py started at %s", datetime.now().strftime("%d/%m/%Y %H:%M:%S")
    )
    logging.info("step_1: Configuration loaded, folders ready and logging initialised - completed successfully.")

    # PART A : database connection
    logging.info("step_2: Connecting to PostgreSQL started")
    engine = create_db_engine(config)
    logging.info("step_2: Connecting to PostgreSQL completed successfully.")

    # PART A : schema initialisation
    logging.info("step_3: Creating pharma_clean_orders and csv_load_audit tables started")
    init_schema(engine, PROJECT_ROOT / config["paths"]["sql_init_file"])
    logging.info("step_3: Table creation completed successfully.")

    # PART B : validation gate for every CSV in the incoming folder
    paths = config["paths"]
    incoming_dir = PROJECT_ROOT / paths["incoming_dir"]
    archive_dir = PROJECT_ROOT / paths["archive_dir"]
    rejected_dir = PROJECT_ROOT / paths["rejected_dir"]
    min_file_size_kb = config.getfloat("validation", "min_file_size_kb")

    csv_files = sorted(incoming_dir.glob("*.csv"))
    logging.info("step_4: Validating incoming files started - %d CSV file(s) found", len(csv_files))
    for file_path in csv_files:
        file_size_kb = round(file_path.stat().st_size / 1024.0, 2)
        logging.info("Checking file: %s (%s KB)", file_path.name, file_size_kb)
        if not validate_file(engine, file_path, file_size_kb, min_file_size_kb, rejected_dir):
            continue  # rejected: go on with the next file
        logging.info("Validation passed for %s", file_path.name)

        # PART C and PART D : cleanse, load, audit and archive
        process_file(engine, file_path, file_size_kb, archive_dir, rejected_dir)

    logging.info("All incoming files processed.")


# =====================================================================
# SCRIPT START : Runs main() only when this file is run directly
# =====================================================================
if __name__ == "__main__":
    main()