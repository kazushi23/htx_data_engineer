import csv
import random
import time
from faker import Faker
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, LongType, StringType

# Initialize Faker
fake = Faker()

# Configurable dataset sizes
NUM_ROWS_A = 50000  # Detection events (50k rows)
NUM_ROWS_B = 1000   # Unique geographical locations
DUPLICATE_RATE = 0.05  # 5% duplicate detection_oids

# File paths
CSV_A = "dataset_A_skewed.csv"
PARQUET_A = "data/dataset_A_skewed.parquet"
PARQUET_B = "data/dataset_B_skewed.parquet"


def create_dataset_A():
    print(f"[INFO] Generating Dataset A with {NUM_ROWS_A} rows...")

    SKEWED_GEO = 1        # hotspot geo_id
    SKEW_FACTOR = 0.60    # 60% of rows belong to geo=1

    with open(CSV_A, mode="w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)

        # Header
        writer.writerow([
            "geographical_location_oid",
            "video_camera_oid",
            "detection_oid",
            "item_name",
            "timestamp_detected"
        ])

        detection_ids_used = set()
        items = [
            "person", "car", "bicycle", "dog", "cat", "bag",
            "bottle", "chair", "tree", "traffic light", "motorcycle",
            "bus", "truck", "backpack", "umbrella", "handbag"
        ]

        for i in range(NUM_ROWS_A):

            # --------------------------
            # 🔥 GEO SKEW INJECTION
            # --------------------------
            if random.random() < SKEW_FACTOR:
                geo_oid = SKEWED_GEO
            else:
                geo_oid = random.randint(2, NUM_ROWS_B)

            camera_oid = random.randint(1, 500)

            # Duplicate logic
            if random.random() < DUPLICATE_RATE and detection_ids_used:
                detection_oid = random.choice(list(detection_ids_used))
            else:
                detection_oid = random.randint(1, 10_000_000)
                detection_ids_used.add(detection_oid)

            item = random.choice(items)
            ts = int(time.time() * 1000) - random.randint(0, 10_000_000_000)

            writer.writerow([geo_oid, camera_oid, detection_oid, item, ts])

            if (i + 1) % 1000 == 0:
                print(f"  Generated {i + 1}/{NUM_ROWS_A} rows...")

    print(f"[OK] Dataset A CSV generated: {CSV_A}")
    print(f"  Total unique detection_oids: {len(detection_ids_used)}")
    print(f"  Total rows (including duplicates): {NUM_ROWS_A}")
    print(f"  Skew injected: {SKEW_FACTOR*100}% rows belong to geo {SKEWED_GEO}")
    print(f"[INFO] Generating Dataset A with {NUM_ROWS_A} rows...")


create_dataset_A()

# os.environ["HADOOP_HOME"] = 
# r"C:\Program Files\Spark\spark-3.3.0-bin-hadoop3\hadoop"
# os.environ["PATH"] += 
# os.pathsep + os.path.join(os.environ["HADOOP_HOME"], "bin")

# # Make sure PySpark worker uses the same Python as the driver
# python_path = r"C:\Users\kf230\anaconda3\envs\pyspark_env\python.exe"
# os.environ["PYSPARK_PYTHON"] = python_path
# os.environ["PYSPARK_DRIVER_PYTHON"] = python_path

# -----------------------------
# Initialize Spark session
# -----------------------------
spark = SparkSession.builder \
    .master("local[*]") \
    .appName("GenerateMockParquet") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

print("Spark session created successfully!")


def convert_A_to_parquet(spark):
    print("[INFO] Converting Dataset A to Parquet...")
    schema = StructType([
        StructField("geographical_location_oid", LongType(), False),
        StructField("video_camera_oid", LongType(), False),
        StructField("detection_oid", LongType(), False),
        StructField("item_name", StringType(), False),
        StructField("timestamp_detected", LongType(), False),
    ])
    df = spark.read.csv(CSV_A, header=True, schema=schema)
    print("\n[INFO] Sample of Dataset A:")
    df.show(5, truncate=False)
    df.write.mode("overwrite").parquet(PARQUET_A)
    print(f"[OK] Dataset A converted to Parquet: {PARQUET_A}")


convert_A_to_parquet(spark)


def create_dataset_B(spark):
    print(f"[INFO] Generating Dataset B with {NUM_ROWS_B} rows...")
    rows = [(oid, f"{fake.city()}, {fake.country()}")
            for oid in range(1, NUM_ROWS_B + 1)
            ]

    schema = StructType([
        StructField("geographical_location_oid", LongType(), False),
        StructField("geographical_location", StringType(), False),
    ])

    df = spark.createDataFrame(rows, schema=schema)
    print("\n[INFO] Sample of Dataset B:")
    df.show(5, truncate=False)
    df.write.mode("overwrite").parquet(PARQUET_B)
    print(f"[OK] Dataset B Parquet generated: {PARQUET_B}")


create_dataset_B(spark)


spark.stop()
print("\n" + "=" * 60)
print("[DONE] All datasets generated successfully!")
print("=" * 60)
print("\nGenerated files:")
print(f"  - {CSV_A}")
print(f"  - {PARQUET_A}/")
print(f"  - {PARQUET_B}/")
print("\nFiles ready for PySpark RDD transformation job.")