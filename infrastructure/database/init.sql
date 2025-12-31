-- 1. CLEANUP
DROP TABLE IF EXISTS fact_sales;
DROP TABLE IF EXISTS dim_customer;
DROP TABLE IF EXISTS fact_product_views;
DROP TABLE IF EXISTS dim_product;
DROP TABLE IF EXISTS dim_store;
DROP TABLE IF EXISTS dim_location;
DROP TABLE IF EXISTS dim_device;
DROP TABLE IF EXISTS dim_referrer;
DROP TABLE IF EXISTS dim_date;

-- 2. DIMENSION TABLES
-- Dimension: Product
CREATE TABLE dim_product (
    product_key SERIAL PRIMARY KEY,
    product_id VARCHAR(50) UNIQUE NOT NULL
);

-- Dimension: Store
CREATE TABLE dim_store (
    store_key SERIAL PRIMARY KEY,
    store_id VARCHAR(50) UNIQUE NOT NULL
);

-- Dimension: Location
CREATE TABLE dim_location (
    location_key SERIAL PRIMARY KEY,
    
    country_code VARCHAR(10),
    country_name VARCHAR(100),
    region_name VARCHAR(100),
    city_name VARCHAR(100),
    latitude DECIMAL(10, 6),
    longitude DECIMAL(10, 6),
    zip_code VARCHAR(20),
    time_zone VARCHAR(10),

    -- Hash created from these fields to ensure uniqueness during ETL (e.g., MD5)
    location_hash VARCHAR(64) UNIQUE NOT NULL
);

-- Dimension: Device (Browser/OS)
CREATE TABLE dim_device (
    device_key SERIAL PRIMARY KEY,

    -- Hash created from user_agent string to check for duplicates quickly
    user_agent_hash VARCHAR(64) UNIQUE NOT NULL,
    
    browser VARCHAR(50),
    os VARCHAR(50),
    user_agent_raw TEXT
);

-- Dimension: Referrer
CREATE TABLE dim_referrer (
    referrer_key SERIAL PRIMARY KEY,
    referrer_url TEXT UNIQUE NOT NULL
);

-- Dimension: Date
CREATE TABLE dim_date (
    date_key INT PRIMARY KEY,       -- Format: YYYYMMDD (e.g., 20251231)
    full_date DATE,
    year INT,
    month INT,
    day INT,
    day_of_week INT,                -- 1 (Sunday) to 7 (Saturday) or ISO standard
    is_weekend BOOLEAN
);

-- 3. FACT TABLE
CREATE TABLE fact_product_views (
    view_id BIGSERIAL PRIMARY KEY,
    
    -- Foreign Keys linking to Dimensions
    product_key INT REFERENCES dim_product(product_key),
    store_key INT REFERENCES dim_store(store_key),
    location_key INT REFERENCES dim_location(location_key),
    device_key INT REFERENCES dim_device(device_key),
    referrer_key INT REFERENCES dim_referrer(referrer_key),
    date_key INT REFERENCES dim_date(date_key),
    
    -- Metadata & Measures
    ip_address VARCHAR(50),         -- Stored for auditing/debugging
    view_timestamp TIMESTAMP,       -- Exact time of the event
    view_hour INT,                  -- 0-23 (Optimization for hourly reports)
    view_count INT DEFAULT 1        -- Measure
);

-- 4. INDEXES
-- Indexes for Fact Table (Optimizing Joins and filtering)
CREATE INDEX idx_fact_date ON fact_product_views(date_key);
CREATE INDEX idx_fact_product ON fact_product_views(product_key);
CREATE INDEX idx_fact_location ON fact_product_views(location_key);
CREATE INDEX idx_fact_store ON fact_product_views(store_key);

-- Indexes for Dimension Tables (Optimizing lookup reports)
CREATE INDEX idx_dim_loc_country ON dim_location(country_name);
CREATE INDEX idx_dim_loc_city ON dim_location(city_name);