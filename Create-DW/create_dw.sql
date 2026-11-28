-- =====================================================================
-- Create-DW : Star schema for the Retail Chain DW (MySQL 8)
-- Drops any pre-existing copy first, including the view.
-- =====================================================================

DROP VIEW IF EXISTS STORE_QUARTERLY_SALES;

SET FOREIGN_KEY_CHECKS = 0;
DROP TABLE IF EXISTS fact_sales;
DROP TABLE IF EXISTS dim_customer;
DROP TABLE IF EXISTS dim_product;
DROP TABLE IF EXISTS dim_supplier;
DROP TABLE IF EXISTS dim_store;
DROP TABLE IF EXISTS dim_time;
SET FOREIGN_KEY_CHECKS = 1;

-- ---------------------------------------------------------------------
-- Dimensions
-- ---------------------------------------------------------------------
CREATE TABLE dim_customer (
    customer_key                INT AUTO_INCREMENT PRIMARY KEY,
    customer_id                 VARCHAR(20) NOT NULL,
    gender                      VARCHAR(10) NOT NULL,
    age_group                   VARCHAR(10) NOT NULL,
    occupation                  VARCHAR(20) NOT NULL,
    city_category               CHAR(1)     NOT NULL,
    stay_in_current_city_years  VARCHAR(3)  NOT NULL,
    marital_status              VARCHAR(10) NOT NULL,
    UNIQUE KEY uq_customer_id (customer_id)
) ENGINE=InnoDB;

CREATE TABLE dim_supplier (
    supplier_key   INT AUTO_INCREMENT PRIMARY KEY,
    supplier_id    VARCHAR(10)  NOT NULL,
    supplier_name  VARCHAR(50)  NOT NULL,
    UNIQUE KEY uq_supplier_id (supplier_id)
) ENGINE=InnoDB;

CREATE TABLE dim_product (
    product_key       INT AUTO_INCREMENT PRIMARY KEY,
    product_id        VARCHAR(20)  NOT NULL,
    product_name      VARCHAR(255) NOT NULL,
    product_category  VARCHAR(20)  NOT NULL,
    UNIQUE KEY uq_product_id (product_id)
) ENGINE=InnoDB;

CREATE TABLE dim_store (
    store_key   INT AUTO_INCREMENT PRIMARY KEY,
    store_id    INT          NOT NULL,
    store_name  VARCHAR(50)  NOT NULL,
    city        VARCHAR(50)  NOT NULL,
    UNIQUE KEY uq_store_id (store_id)
) ENGINE=InnoDB;

CREATE TABLE dim_time (
    time_key      INT AUTO_INCREMENT PRIMARY KEY,
    full_date     DATE         NOT NULL,
    hour_of_day   TINYINT      NOT NULL,
    day_of_month  TINYINT      NOT NULL,
    month_num     TINYINT      NOT NULL,
    quarter_num   TINYINT      NOT NULL,
    year_num      SMALLINT     NOT NULL,
    day_of_week   VARCHAR(10)  NOT NULL,          -- Monday .. Sunday
    day_type      VARCHAR(7)   NOT NULL,          -- Weekday / Weekend
    season        VARCHAR(6)   NOT NULL,          -- Spring / Summer / Fall / Winter
    half_year     TINYINT      NOT NULL,          -- 1 = Jan-Jun, 2 = Jul-Dec
    UNIQUE KEY uq_time (full_date, hour_of_day),
    CONSTRAINT chk_day_type CHECK (day_type IN ('Weekday','Weekend')),
    CONSTRAINT chk_half     CHECK (half_year IN (1,2)),
    CONSTRAINT chk_quarter  CHECK (quarter_num BETWEEN 1 AND 4)
) ENGINE=InnoDB;

-- ---------------------------------------------------------------------
-- Fact: one row = one transaction (one product in one cart)
-- ---------------------------------------------------------------------
CREATE TABLE fact_sales (
    sales_key        BIGINT AUTO_INCREMENT PRIMARY KEY,
    transaction_id   VARCHAR(20)   NOT NULL,
    customer_key     INT           NOT NULL,
    product_key      INT           NOT NULL,
    supplier_key     INT           NOT NULL,
    store_key        INT           NOT NULL,
    time_key         INT           NOT NULL,
    quantity         INT           NOT NULL,
    revenue          DECIMAL(14,2) NOT NULL,      -- quantity * unit_price
    sales_mode       VARCHAR(10)   NOT NULL,      -- Online / Periodic
    processing_mode  VARCHAR(10)   NOT NULL,      -- Direct / Cached / Shed
    CONSTRAINT fk_fact_customer FOREIGN KEY (customer_key) REFERENCES dim_customer (customer_key),
    CONSTRAINT fk_fact_product  FOREIGN KEY (product_key)  REFERENCES dim_product  (product_key),
    CONSTRAINT fk_fact_supplier FOREIGN KEY (supplier_key) REFERENCES dim_supplier (supplier_key),
    CONSTRAINT fk_fact_store    FOREIGN KEY (store_key)    REFERENCES dim_store    (store_key),
    CONSTRAINT fk_fact_time     FOREIGN KEY (time_key)     REFERENCES dim_time     (time_key),
    CONSTRAINT chk_sales_mode   CHECK (sales_mode IN ('Online','Periodic')),
    INDEX idx_fact_txn (transaction_id)
) ENGINE=InnoDB;
