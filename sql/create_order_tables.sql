CREATE TABLE IF NOT EXISTS pharma_clean_orders (
    order_id         VARCHAR(20) PRIMARY KEY,
    hcp_name         VARCHAR(120) NOT NULL,
    territory        VARCHAR(30) NOT NULL,
    drug_code        VARCHAR(20) NOT NULL,
    vials_qty        INT NOT NULL,
    unit_price       NUMERIC(10, 2) NOT NULL,
    rebate_pct       NUMERIC(5, 2) NOT NULL,
    net_amount       NUMERIC(12, 2) NOT NULL,
    order_date       DATE NOT NULL,
    order_status     VARCHAR(20) NOT NULL,
    loaded_at        TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS csv_load_audit (
    audit_id         SERIAL PRIMARY KEY,
    file_name        VARCHAR(120) NOT NULL,
    file_size_kb     NUMERIC(10, 2) NOT NULL,
    status           VARCHAR(20) NOT NULL,
    rows_read        INT NOT NULL,
    rows_loaded      INT NOT NULL,
    remarks          TEXT,
    processed_at     TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
