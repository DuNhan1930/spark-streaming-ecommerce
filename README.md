# Real-Time E-commerce Analytics Pipeline

---

## Project Requirements

### Overview

This problem solves the integration of `Kafka` and `Spark`. It utilizes `Spark` to consume data from `Kafka`, performs processing and calculations, and stores the results into a `PostgreSQL` database.

### Problem Statement

**Input:**

* **Kafka:** A local `Kafka` cluster setup where a `topic` contains user behavior data on a website (clickstream logs).
* **Spark:** A local `Spark` cluster installed via Docker.
* **Data Schema:** Unstructured or semi-structured JSON logs containing timestamps, IPs, user agents, and product interactions.

**Output:**

* **Data Warehouse:** A Star Schema in `PostgreSQL` containing:
    * **Fact Table:** `fact_product_views`
    * **Dimensions:** `dim_product`, `dim_store`, `dim_location` (enriched via IP), `dim_device` (parsed User Agent), `dim_date`, `dim_referrer`.


* **Real-time Dashboard:** A Streamlit interface visualizing key metrics:
    * Top 10 products with the highest views in the current day.
    * Top 10 countries with the highest views (derived from IP).
    * Top referrer URLs.
    * Hourly traffic distribution.
    * Browser usage statistics.

![Architecture](resources/images/dashboard.png)

---

## Implementation Guide

### 📂 Project Structure

```text
.
├── config//
├── resources/
│   ├── data/
│   └── images/
├── src/
│   ├── dashboard/
│   ├── jobs/
│   └── utils/
├── infrastructure/
│   ├── database/
│   ├── hadoop_conf/
│   └── docker-compose.yml
├── build/
│   └── spark-client/
└── requirements.txt
```

### Step-by-Step Instructions

#### Step 1: Start the Infrastructure

Navigate to the `infrastructure` directory and start the Docker containers.

```bash
docker compose -f infrastructure/docker-compose.yml up -d --build
```

*Wait for a few moments for the Hadoop and Postgres services to fully initialize.*

#### Step 2: Initialize the Database

Execute the local SQL script to create the necessary tables (Dimensions and Fact) in PostgreSQL.

```bash
cat infrastructure/database/init.sql | docker exec -i postgres psql -U postgres -d postgres
```

#### Step 3: Submit the Spark Streaming Job

This job runs inside the `spark-client` container. It reads from Kafka, performs ETL, looks up locations, parses user agents, and writes to Postgres.

```bash
docker exec -it infrastructure-spark-client-1 bash -c "source /home/spark/miniconda3/bin/activate pyspark_conda_env && spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 /spark/src/jobs/main_etl.py"
```

#### Step 4: Launch the Real-Time Dashboard

Open a new terminal on your **host machine** (outside Docker) to run the visualization app.

1. **Install dependencies:**
```bash
pip install -r requirements.txt
```


2. **Run Streamlit:**
```bash
# Run from the root directory of the project
streamlit run src/dashboard/app.py
```


3. **Access:** Open your web browser at `http://localhost:8501`.

---

### Clean Up

To stop all services and remove containers:

```bash
docker compose -f infrastructure/docker-compose.yml down
```

To stop services and **delete all data** (reset database and logs):

```bash
docker compose -f infrastructure/docker-compose.yml down -v
```