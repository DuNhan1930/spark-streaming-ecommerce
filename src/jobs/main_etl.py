import os
import sys
import hashlib
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, udf, lit, to_timestamp, hour, year, month, dayofmonth, date_format
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType, FloatType
import IP2Location
import psycopg2
from user_agents import parse

# 1. CONFIGURATION
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_SUBSCRIBE", "product_view")
KAFKA_USER = os.getenv("KAFKA_USER")
KAFKA_PASS = os.getenv("KAFKA_PASS")

PG_HOST = "postgres"
PG_PORT = "5432"
PG_DB = os.getenv("POSTGRES_DB", "postgres")
PG_USER = os.getenv("POSTGRES_USER", "postgres")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "password")

PG_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
PG_PROPS = {
    "user": PG_USER,
    "password": PG_PASS,
    "driver": "org.postgresql.Driver"
}

IP2LOC_DB_PATH = "/spark/resources/data/IP2LOCATION-LITE-DB11.BIN"

# 2. SCHEMAS
log_schema = StructType([
    StructField("_id", StringType(), True),
    StructField("time_stamp", LongType(), True),
    StructField("ip", StringType(), True),
    StructField("user_agent", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("store_id", StringType(), True),
    StructField("referrer_url", StringType(), True),
    StructField("current_url", StringType(), True)
])

location_schema = StructType([
    StructField("country_code", StringType(), True),
    StructField("country_name", StringType(), True),
    StructField("region_name", StringType(), True),
    StructField("city_name", StringType(), True),
    StructField("latitude", FloatType(), True),
    StructField("longitude", FloatType(), True),
    StructField("zip_code", StringType(), True),
    StructField("time_zone", StringType(), True),
    StructField("location_hash", StringType(), True)
])


# 3. HELPER FUNCTIONS
def get_location_data(ip_address):
    try:
        if not os.path.exists(IP2LOC_DB_PATH):
            return None

        database = IP2Location.IP2Location(IP2LOC_DB_PATH)
        rec = database.get_all(ip_address)

        if rec:
            c_long = rec.country_long if rec.country_long else ""
            reg = rec.region if rec.region else ""
            cit = rec.city if rec.city else ""

            raw_str = f"{c_long}|{reg}|{cit}"
            loc_hash = hashlib.md5(raw_str.encode('utf-8')).hexdigest()

            return (
                rec.country_short, rec.country_long, rec.region, rec.city,
                rec.latitude, rec.longitude, rec.zipcode, rec.timezone, loc_hash
            )
    except Exception as e:
        return None
    return None


enrich_ip_udf = udf(get_location_data, location_schema)


def get_pg_connection():
    return psycopg2.connect(
        host=PG_HOST, port=PG_PORT, database=PG_DB, user=PG_USER, password=PG_PASS
    )


def upsert_dimension(conn, table, key_col, hash_col, val_col, value_data):
    cur = conn.cursor()
    try:
        if table == "dim_location":
            sql = """
                  INSERT INTO dim_location (country_code, country_name, region_name, city_name,
                                            latitude, longitude, zip_code, time_zone, location_hash)
                  VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT (location_hash) DO NOTHING;
                  """
            cur.execute(sql, value_data)
            cur.execute("SELECT location_key FROM dim_location WHERE location_hash = %s", (value_data[-1],))

        elif table == "dim_product":
            cur.execute(f"INSERT INTO {table} (product_id) VALUES (%s) ON CONFLICT (product_id) DO NOTHING",
                        (value_data,))
            cur.execute(f"SELECT product_key FROM {table} WHERE product_id = %s", (value_data,))

        elif table == "dim_store":
            cur.execute(f"INSERT INTO {table} (store_id) VALUES (%s) ON CONFLICT (store_id) DO NOTHING", (value_data,))
            cur.execute(f"SELECT store_key FROM {table} WHERE store_id = %s", (value_data,))

        elif table == "dim_referrer":
            cur.execute(f"INSERT INTO {table} (referrer_url) VALUES (%s) ON CONFLICT (referrer_url) DO NOTHING",
                        (value_data,))
            cur.execute(f"SELECT referrer_key FROM {table} WHERE referrer_url = %s", (value_data,))

        elif table == "dim_device":
            # Logic update: If hash already exists but Browser/OS is Unknown, we can Update (Option)
            # Here we keep DO NOTHING for simplicity, need to delete old data to update new one.
            sql = """
                  INSERT INTO dim_device (user_agent_hash, browser, os, user_agent_raw)
                  VALUES (%s, %s, %s, %s) ON CONFLICT (user_agent_hash) DO NOTHING;
                  """
            cur.execute(sql, value_data)
            cur.execute("SELECT device_key FROM dim_device WHERE user_agent_hash = %s", (value_data[0],))

        elif table == "dim_date":
            sql = """
                  INSERT INTO dim_date (date_key, full_date, year, month, day, day_of_week, is_weekend)
                  VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT (date_key) DO NOTHING;
                  """
            cur.execute(sql, value_data)
            conn.commit()
            return value_data[0]

        result = cur.fetchone()
        conn.commit()
        return result[0] if result else None

    except Exception as e:
        print(f"Error upserting {table}: {e}")
        conn.rollback()
        return None
    finally:
        cur.close()


def process_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    print(f"--- Processing Batch: {batch_id} ---")
    batch_df.cache()

    rows = batch_df.select(
        "product_id", "store_id", "referrer_url", "user_agent", "event_time",
        "location_data.country_code", "location_data.country_name", "location_data.region_name",
        "location_data.city_name", "location_data.latitude", "location_data.longitude",
        "location_data.zip_code", "location_data.time_zone", "location_data.location_hash"
    ).collect()

    conn = get_pg_connection()

    # Maps
    product_map = {}
    store_map = {}
    location_map = {}
    device_map = {}
    referrer_map = {}
    date_map = {}

    for row in rows:
        # --- Product ---
        if row.product_id and row.product_id not in product_map:
            pk = upsert_dimension(conn, "dim_product", "product_key", "product_id", "product_id", row.product_id)
            product_map[row.product_id] = pk

        # --- Store ---
        if row.store_id and row.store_id not in store_map:
            sk = upsert_dimension(conn, "dim_store", "store_key", "store_id", "store_id", row.store_id)
            store_map[row.store_id] = sk

        # --- Location ---
        lh = row.location_hash
        if lh and lh not in location_map:
            loc_tuple = (row.country_code, row.country_name, row.region_name, row.city_name,
                         row.latitude, row.longitude, row.zip_code, row.time_zone, lh)
            lk = upsert_dimension(conn, "dim_location", "location_key", "location_hash", None, loc_tuple)
            location_map[lh] = lk

        # --- Device (User Agent)
        if row.user_agent:
            ua_hash = hashlib.md5(row.user_agent.encode('utf-8')).hexdigest()
            if ua_hash not in device_map:
                try:
                    # Parse User Agent
                    ua_parsed = parse(row.user_agent)
                    browser_name = ua_parsed.browser.family
                    os_name = ua_parsed.os.family
                except Exception:
                    browser_name = "Unknown"
                    os_name = "Unknown"

                dev_tuple = (ua_hash, browser_name, os_name, row.user_agent)
                dk = upsert_dimension(conn, "dim_device", "device_key", "user_agent_hash", None, dev_tuple)
                device_map[ua_hash] = dk

        # --- Referrer ---
        if row.referrer_url and row.referrer_url not in referrer_map:
            rk = upsert_dimension(conn, "dim_referrer", "referrer_key", "referrer_url", "referrer_url",
                                  row.referrer_url)
            referrer_map[row.referrer_url] = rk

        # --- Date ---
        if row.event_time:
            dt = row.event_time
            date_key = int(dt.strftime("%Y%m%d"))
            if date_key not in date_map:
                is_weekend = dt.weekday() >= 5
                date_tuple = (date_key, dt.date(), dt.year, dt.month, dt.day, dt.isoweekday(), is_weekend)
                upsert_dimension(conn, "dim_date", "date_key", None, None, date_tuple)
                date_map[date_key] = date_key

    conn.close()

    # Create DataFrames from Maps
    spark = SparkSession.builder.getOrCreate()
    prod_df = spark.createDataFrame([(k, v) for k, v in product_map.items()], ["p_id", "p_key"])
    store_df = spark.createDataFrame([(k, v) for k, v in store_map.items()], ["s_id", "s_key"])
    loc_df = spark.createDataFrame([(k, v) for k, v in location_map.items()], ["l_hash", "l_key"])
    dev_df = spark.createDataFrame([(k, v) for k, v in device_map.items()], ["ua_hash", "d_key"])
    ref_df = spark.createDataFrame([(k, v) for k, v in referrer_map.items()], ["r_url", "r_key"])

    # Join & Transform
    ua_hash_udf = udf(lambda x: hashlib.md5(x.encode('utf-8')).hexdigest() if x else None, StringType())

    enriched_df = batch_df \
        .withColumn("ua_hash_join", ua_hash_udf(col("user_agent"))) \
        .withColumn("date_key_calc", (
                year(col("event_time")) * 10000 + month(col("event_time")) * 100 + dayofmonth(col("event_time"))).cast(
        IntegerType()))

    final_df = enriched_df \
        .join(prod_df, enriched_df.product_id == prod_df.p_id, "left") \
        .join(store_df, enriched_df.store_id == store_df.s_id, "left") \
        .join(loc_df, enriched_df.location_data.location_hash == loc_df.l_hash, "left") \
        .join(dev_df, enriched_df.ua_hash_join == dev_df.ua_hash, "left") \
        .join(ref_df, enriched_df.referrer_url == ref_df.r_url, "left") \
        .select(
        col("p_key").alias("product_key"),
        col("s_key").alias("store_key"),
        col("l_key").alias("location_key"),
        col("d_key").alias("device_key"),
        col("r_key").alias("referrer_key"),
        col("date_key_calc").alias("date_key"),

        col("ip").alias("ip_address"),
        col("event_time").alias("view_timestamp"),
        hour(col("event_time")).alias("view_hour"),
        lit(1).alias("view_count")
    )

    print("Writing to fact_product_views...")
    try:
        final_df.write \
            .mode("append") \
            .jdbc(PG_URL, "fact_product_views", properties=PG_PROPS)
    except Exception as e:
        print(f"Error writing batch: {e}")

    batch_df.unpersist()


# 4. MAIN PIPELINE
if __name__ == "__main__":
    spark = SparkSession.builder \
        .appName("KafkaToPostgres_StarSchema") \
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    raw_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
        .option("subscribe", KAFKA_TOPIC) \
        .option("kafka.security.protocol", "SASL_PLAINTEXT") \
        .option("kafka.sasl.mechanism", "PLAIN") \
        .option("kafka.sasl.jaas.config",
                f'org.apache.kafka.common.security.plain.PlainLoginModule required username="{KAFKA_USER}" password="{KAFKA_PASS}";') \
        .option("startingOffsets", "latest") \
        .load()

    parsed_stream = raw_stream \
        .select(from_json(col("value").cast("string"), log_schema).alias("data")) \
        .select("data.*") \
        .withColumn("event_time", to_timestamp(col("time_stamp"))) \
        .withColumn("location_data", enrich_ip_udf(col("ip")))

    query = parsed_stream.writeStream \
        .foreachBatch(process_batch) \
        .trigger(processingTime="15 seconds") \
        .start()

    query.awaitTermination()