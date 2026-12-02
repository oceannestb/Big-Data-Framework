import os
import time
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf
from pyspark.sql.types import StringType
from pyspark.sql.window import Window


def build_spark() -> SparkSession:
    bucket = os.environ.get("LAB_BUCKET_NAME") or os.environ["KUBERNETES_NAMESPACE"]
    os.environ["LAB_BUCKET_NAME"] = bucket
    iceberg_pkg = os.environ.get(
        "ICEBERG_PACKAGE", "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0"
    )
    builder = (
        SparkSession.builder.appName("lab-silver-pyspark")
        .master("local[*]")
        .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lab", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lab.type", "hadoop")
        .config("spark.sql.catalog.lab.warehouse", f"s3a://{bucket}/warehouse")
    )
    # Only pass spark.jars.packages if Iceberg isn't already on classpath
    if os.environ.get("LOAD_ICEBERG_PKG", "1") == "1":
        builder = builder.config("spark.jars.packages", iceberg_pkg)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def main() -> None:
    spark = build_spark()
    bucket = os.environ["LAB_BUCKET_NAME"]

    # Bronze layer
    users_bronze = (
        spark.read.csv(
            f"s3a://{bucket}/bronze/users.csv",
            header=True,
            inferSchema=True,
            samplingRatio=0.01,
            multiLine=True,
        )
        .cache()
    )
    orders_bronze = (
        spark.read.csv(
            f"s3a://{bucket}/bronze/orders.csv",
            header=True,
            inferSchema=True,
            samplingRatio=0.01,
            multiLine=True,
        )
        .cache()
    )

    print("Bronze counts (users, orders):", users_bronze.count(), orders_bronze.count())

    # Silver users (DataFrame API)
    users_typed = (
        users_bronze.select(
            F.col("uuid").cast("string").alias("user_id"),
            F.trim("username").alias("username"),
            F.trim("name").alias("name"),
                F.lower(F.trim("email")).alias("email"),
            F.col("birthdate").cast("date").alias("birthdate"),
            F.split(F.col("address"), "\n").alias("address_lines"),
        )
        .withColumn("street", F.try_element_at("address_lines", 1))
        .withColumn("address_line_2", F.try_element_at("address_lines", 2))
        .drop("address_lines")
    )

    stg_users = users_typed.select(
        "user_id",
        "username",
        "name",
        "email",
        "birthdate",
        "street",
        F.regexp_extract("address_line_2", "^(.+), [A-Z]{2} [0-9]{5}$", 1).alias("city"),
        F.regexp_extract("address_line_2", "([A-Z]{2}) ([0-9]{5})$", 1).alias("state"),
        F.regexp_extract("address_line_2", "([A-Z]{2}) ([0-9]{5})$", 2).alias("zip_code"),
    ).withColumn(
        "city", F.when(F.col("city") == "", None).otherwise(F.col("city"))
    )

    # Silver orders with window deduplication
    orders_typed = orders_bronze.select(
        F.col("uuid").cast("string").alias("order_id"),
        F.col("user_uuid").cast("string").alias("user_id"),
        F.col("date").cast("timestamp").alias("ordered_at"),
        F.col("quantity").cast("int").alias("quantity"),
        F.lower(F.trim("product")).alias("product"),
    )

    orders_with_dups = orders_typed.unionByName(orders_typed.limit(3))
    dedup_window = Window.partitionBy("order_id").orderBy(F.col("ordered_at").desc())
    stg_orders = (
        orders_with_dups.withColumn("rn", F.row_number().over(dedup_window))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    # Spark SQL parity check
    orders_typed.createOrReplaceTempView("orders_typed")
    stg_orders_sql = spark.sql(
        """
        SELECT order_id, user_id, ordered_at, quantity, product
        FROM (
            SELECT *,
                   row_number() OVER (PARTITION BY order_id ORDER BY ordered_at DESC) AS rn
            FROM orders_typed
        )
        WHERE rn = 1
        """
    )
    assert stg_orders.count() == stg_orders_sql.count()
    assert set(stg_orders.columns) == set(stg_orders_sql.columns)

    # Write Parquet to S3
    stg_users.write.mode("overwrite").parquet(f"s3a://{bucket}/silver/spark/users.parquet")
    stg_orders.write.mode("overwrite").parquet(f"s3a://{bucket}/silver/spark/orders.parquet")

    users_silver = spark.read.parquet(f"s3a://{bucket}/silver/spark/users.parquet")
    orders_silver = spark.read.parquet(f"s3a://{bucket}/silver/spark/orders.parquet")
    assert users_silver.count() == users_bronze.count()
    assert orders_silver.count() == stg_orders.count()

    # Write Iceberg tables
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lab.silver")
    stg_users.writeTo("lab.silver.users").createOrReplace()
    stg_orders.writeTo("lab.silver.orders").createOrReplace()

    # Exercise 1: birthdate_is_valid (DataFrame API vs Spark SQL)
    first_orders_df = stg_orders.groupBy("user_id").agg(
        F.min("ordered_at").alias("first_order_at")
    )
    ex1_df = (
        stg_users.join(first_orders_df, on="user_id", how="left")
        .withColumn(
            "birthdate_is_valid",
            F.when(
                F.col("first_order_at").isNotNull()
                & (F.col("birthdate") > F.col("first_order_at").cast("date")),
                F.lit(False),
            ).otherwise(F.lit(True)),
        )
        .select("user_id", "birthdate_is_valid")
    )

    stg_users.createOrReplaceTempView("stg_users")
    stg_orders.createOrReplaceTempView("stg_orders")
    ex1_sql = spark.sql(
        """
        WITH first_order AS (
            SELECT user_id, min(ordered_at) AS first_order_at
            FROM stg_orders
            GROUP BY user_id
        )
        SELECT u.user_id,
               CASE
                   WHEN fo.first_order_at IS NOT NULL
                        AND u.birthdate > CAST(fo.first_order_at AS DATE) THEN false
                   ELSE true
               END AS birthdate_is_valid
        FROM stg_users u
        LEFT JOIN first_order fo ON u.user_id = fo.user_id
        """
    )
    assert ex1_df.filter(~F.col("birthdate_is_valid")).count() == ex1_sql.filter(
        ~F.col("birthdate_is_valid")
    ).count()
    print(
        "Exercise 1 invalid birthdates count:",
        ex1_df.filter(~F.col("birthdate_is_valid")).count(),
    )

    # Exercise 2: Python UDF vs pandas_udf timing on zip_code extraction
    @F.udf(StringType())
    def py_zip_udf(addr: str | None) -> str | None:
        if not addr:
            return None
        lines = addr.splitlines()
        if not lines:
            return None
        parts = lines[-1].split()
        return parts[-1] if len(parts) >= 2 and len(parts[-1]) == 5 and parts[-1].isdigit() else None

    @pandas_udf(StringType())
    def pd_zip_udf(s: pd.Series) -> pd.Series:
        extracted = s.fillna("").str.extract(r"([0-9]{5})$")[0]
        return extracted.where(extracted.notna() & (extracted != ""), None)

    t0 = time.perf_counter()
    _ = users_bronze.select(py_zip_udf("address").alias("z")).collect()
    t_py = time.perf_counter() - t0

    t1 = time.perf_counter()
    _ = users_bronze.select(pd_zip_udf("address").alias("z")).collect()
    t_pd = time.perf_counter() - t1

    t2 = time.perf_counter()
    _ = stg_users.select("zip_code").collect()
    t_rx = time.perf_counter() - t2
    print(f"Exercise 2 timing -> py_udf: {t_py:.4f}s | pandas_udf: {t_pd:.4f}s | regexp_extract: {t_rx:.4f}s")

    # Exercise 4: Iceberg append & time travel (VERSION AS OF)
    sample_row = stg_orders.limit(1).withColumn("product", F.lit("iceberg-append-test"))
    sample_row.writeTo("lab.silver.orders").append()
    snaps = spark.sql(
        "SELECT snapshot_id, operation, committed_at FROM lab.silver.orders.snapshots ORDER BY committed_at"
    ).collect()
    print("Exercise 4 snapshot count:", len(snaps))
    if len(snaps) >= 2:
        first_snap_id = snaps[0]["snapshot_id"]
        prev_count = spark.sql(
            f"SELECT count(*) AS cnt FROM lab.silver.orders VERSION AS OF {first_snap_id}"
        ).collect()[0]["cnt"]
        curr_count = spark.table("lab.silver.orders").count()
        print(f"Exercise 4 VERSION AS OF {first_snap_id}: {prev_count} vs current: {curr_count}")

    spark.stop()


if __name__ == "__main__":
    main()
