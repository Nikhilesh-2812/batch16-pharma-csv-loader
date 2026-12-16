# Pharma CSV Loader

Loads daily hospital specialty-pharmacy order feeds (CSV) into PostgreSQL.

Pipeline: validate file (size and columns) -> clean with pandas -> load idempotently
into `pharma_clean_orders` -> write a row to `csv_load_audit` -> archive or reject the file.

## Setup
1. Install PostgreSQL and create the database and user (see `config/settings.example.ini`).
2. Copy `config/settings.example.ini` to `config/settings.ini` and fill in the real values.
3. Install the packages: `pip install -r requirements.txt`
4. Run: `python src/csv_to_db_loader.py`

## Folders
- `data/incoming/` new feeds, `data/archive/` loaded files, `data/rejected/` failed files
- `sql/` table definitions, `logs/` run logs (not committed)
