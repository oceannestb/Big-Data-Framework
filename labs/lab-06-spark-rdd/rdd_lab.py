from operator import add
import re
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("lab-rdd").master("local[*]").getOrCreate()
sc = spark.sparkContext
sc.setLogLevel("ERROR")

# 1. RDD creation and partitions
users_lines = sc.textFile("users.csv")
orders_lines = sc.textFile("orders.csv")
print("Default partitions (users, orders):", users_lines.getNumPartitions(), orders_lines.getNumPartitions())

orders_repartitioned = orders_lines.repartition(8)
print("Repartitioned orders partitions:", orders_repartitioned.getNumPartitions())

# 2. Lazy evaluation and lineage
header = orders_lines.first()
orders_data = orders_lines.filter(lambda line: line != header and line.strip() != "")
print("Lineage:\n" + orders_data.toDebugString().decode())
print("Orders row count (without header):", orders_data.count())

# 3. Multiline address workaround via leading UUID
uuid_re = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
print("Raw users_lines count:", users_lines.count())
users_records = users_lines.filter(lambda line: uuid_re.match(line) is not None)
print("Filtered users_records count:", users_records.count())

# 4. Manual parsing of orders
def parse_order(line):
    order_id, user_id, date, quantity, product = line.split(",")
    return {
        "order_id": order_id,
        "user_id": user_id,
        "date": date,
        "quantity": int(quantity),
        "product": product.strip().lower(),
    }

orders_rdd = orders_data.map(parse_order).cache()
print("Sample parsed orders:", orders_rdd.take(3))

# 5. reduceByKey vs groupByKey
user_quantity = orders_rdd.map(lambda o: (o["user_id"], o["quantity"])).reduceByKey(add)
user_quantity_grouped = (
    orders_rdd
    .map(lambda o: (o["user_id"], o["quantity"]))
    .groupByKey()
    .mapValues(sum)
)
print("reduceByKey sample:", user_quantity.take(5))
print("groupByKey sample:", user_quantity_grouped.take(5))

# 6. Manual deduplication on order_id keeping most recent date
def most_recent(order_a, order_b):
    return order_a if order_a["date"] > order_b["date"] else order_b

orders_dedup = (
    orders_rdd
    .map(lambda o: (o["order_id"], o))
    .reduceByKey(most_recent)
    .values()
)
print("Before vs after dedup:", orders_rdd.count(), orders_dedup.count())

# 7. Joining orders with users
def parse_user_for_join(line):
    fields = line.split(",")
    return fields[0], fields[1]

users_kv = users_records.map(parse_user_for_join)
orders_kv = orders_rdd.map(lambda o: (o["user_id"], o))
enriched = orders_kv.join(users_kv)
print("Joined sample:", enriched.take(3))

# Exercise 1: aggregateByKey -> (order_count, total_quantity) and average order quantity
agg_stats = orders_rdd.map(lambda o: (o["user_id"], o["quantity"])).aggregateByKey(
    (0, 0),
    lambda acc, q: (acc[0] + 1, acc[1] + q),
    lambda acc1, acc2: (acc1[0] + acc2[0], acc1[1] + acc2[1]),
)
avg_per_user = agg_stats.mapValues(lambda c_q: c_q[1] / c_q[0])
print("Exercise 1 avg quantity sample:", avg_per_user.take(5))

# Exercise 2: Inject fake user_id and leftOuterJoin to find unmatched orders
orders_with_fake = orders_rdd.union(
    sc.parallelize([{
        "order_id": "fake-order-001",
        "user_id": "00000000-0000-0000-0000-000000000000",
        "date": "2026-12-01",
        "quantity": 1,
        "product": "test-item",
    }])
)
unmatched_orders = (
    orders_with_fake
    .map(lambda o: (o["user_id"], o))
    .leftOuterJoin(users_kv)
    .filter(lambda kv: kv[1][1] is None)
)
print("Exercise 2 unmatched order count:", unmatched_orders.count())

# Exercise 3: DataFrame equivalent and explain()
orders_df = spark.read.csv("orders.csv", header=True, inferSchema=True)
df_user_qty = orders_df.groupBy("user_uuid").agg(F.sum("quantity").alias("total_quantity"))
print("Exercise 3 DataFrame plan:")
df_user_qty.explain()

# Exercise 4: Timing with and without cache()
orders_uncached = orders_data.map(parse_order)
user_qty_uncached = orders_uncached.map(lambda o: (o["user_id"], o["quantity"])).reduceByKey(add)

t0 = time.perf_counter()
_ = orders_rdd.count()
_ = user_quantity.count()
t_cached = time.perf_counter() - t0

t1 = time.perf_counter()
_ = orders_uncached.count()
_ = user_qty_uncached.count()
t_uncached = time.perf_counter() - t1

print(f"Exercise 4 timing -> cached: {t_cached:.4f}s | uncached: {t_uncached:.4f}s")

spark.stop()
