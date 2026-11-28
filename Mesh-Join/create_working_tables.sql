-- =====================================================================
-- Working tables (not part of the star). Run after create_dw.sql.
-- Drops only its own tables.
-- =====================================================================

DROP TABLE IF EXISTS live_cache;
DROP TABLE IF EXISTS shed_table;
DROP TABLE IF EXISTS periodic_sales_data;
DROP TABLE IF EXISTS product_master;
DROP TABLE IF EXISTS customer_master;

-- ---------------------------------------------------------------------
-- Master data (disk-resident, read by MESHJOIN in 500-tuple partitions)
-- row_id is contiguous 1..N, so partition k (0-based) is:
--   WHERE row_id > k*500 AND row_id <= (k+1)*500
-- Load rows in one pass, in a fixed order, so row_id has no gaps.
-- ---------------------------------------------------------------------
CREATE TABLE customer_master (
    row_id                      INT AUTO_INCREMENT PRIMARY KEY,
    customer_id                 VARCHAR(20) NOT NULL,
    gender                      VARCHAR(10) NOT NULL,
    age_group                   VARCHAR(10) NOT NULL,
    occupation                  VARCHAR(20) NOT NULL,
    city_category               CHAR(1)     NOT NULL,
    stay_in_current_city_years  VARCHAR(3)  NOT NULL,
    marital_status              VARCHAR(10) NOT NULL,
    UNIQUE KEY uq_cm_customer (customer_id)
) ENGINE=InnoDB;

CREATE TABLE product_master (
    row_id            INT AUTO_INCREMENT PRIMARY KEY,
    product_id        VARCHAR(20)  NOT NULL,
    product_name      VARCHAR(255) NOT NULL,
    product_category  VARCHAR(20)  NOT NULL,
    supplier_id       VARCHAR(10)  NOT NULL,
    supplier_name     VARCHAR(50)  NOT NULL,
    UNIQUE KEY uq_pm_product (product_id)
) ENGINE=InnoDB;

-- ---------------------------------------------------------------------
-- Staging table for store (periodic) sales.
-- Sorted by event_time, split into 48 groups (release_hour 0..47).
-- ---------------------------------------------------------------------
CREATE TABLE periodic_sales_data (
    row_id          INT AUTO_INCREMENT PRIMARY KEY,
    transaction_id  VARCHAR(20)   NOT NULL,
    customer_id     VARCHAR(20)   NOT NULL,
    product_id      VARCHAR(20)   NOT NULL,
    quantity        INT           NOT NULL,
    unit_price      DECIMAL(10,2) NOT NULL,
    event_time      DATETIME      NOT NULL,
    sales_mode      VARCHAR(10)   NOT NULL DEFAULT 'Periodic',
    release_hour    TINYINT       NOT NULL,
    released        TINYINT(1)    NOT NULL DEFAULT 0,
    INDEX idx_release (release_hour, released)
) ENGINE=InnoDB;

-- ---------------------------------------------------------------------
-- Shed table: periodic transactions pushed to disk under peak load.
-- shed_flag: 0 = waiting, 1 = read back and processed.
-- ---------------------------------------------------------------------
CREATE TABLE shed_table (
    shed_id         BIGINT AUTO_INCREMENT PRIMARY KEY,
    transaction_id  VARCHAR(20)   NOT NULL,
    customer_id     VARCHAR(20)   NOT NULL,
    product_id      VARCHAR(20)   NOT NULL,
    quantity        INT           NOT NULL,
    unit_price      DECIMAL(10,2) NOT NULL,
    event_time      DATETIME      NOT NULL,
    sales_mode      VARCHAR(10)   NOT NULL DEFAULT 'Periodic',
    shed_flag       TINYINT(1)    NOT NULL DEFAULT 0,
    shed_time       DATETIME      NOT NULL DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_shed_flag (shed_flag, shed_id)
) ENGINE=InnoDB;

-- ---------------------------------------------------------------------
-- BONUS: Live (online) join results land here first, then are copied
-- into the DW during slow periods and deleted. Holds the fully
-- enriched row so the copy step needs no re-join.
-- ---------------------------------------------------------------------
CREATE TABLE live_cache (
    cache_id                    BIGINT AUTO_INCREMENT PRIMARY KEY,
    transaction_id              VARCHAR(20)   NOT NULL,
    customer_id                 VARCHAR(20)   NOT NULL,
    gender                      VARCHAR(10)   NOT NULL,
    age_group                   VARCHAR(10)   NOT NULL,
    occupation                  VARCHAR(20)   NOT NULL,
    city_category               CHAR(1)       NOT NULL,
    stay_in_current_city_years  VARCHAR(3)    NOT NULL,
    marital_status              VARCHAR(10)   NOT NULL,
    product_id                  VARCHAR(20)   NOT NULL,
    product_name                VARCHAR(255)  NOT NULL,
    product_category            VARCHAR(20)   NOT NULL,
    supplier_id                 VARCHAR(10)   NOT NULL,
    supplier_name               VARCHAR(50)   NOT NULL,
    store_id                    INT           NOT NULL,
    quantity                    INT           NOT NULL,
    unit_price                  DECIMAL(10,2) NOT NULL,
    event_time                  DATETIME      NOT NULL,
    sales_mode                  VARCHAR(10)   NOT NULL DEFAULT 'Online',
    cached_at                   DATETIME      NOT NULL DEFAULT CURRENT_TIMESTAMP
) ENGINE=InnoDB;
