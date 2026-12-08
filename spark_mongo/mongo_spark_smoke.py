import os
from pyspark.sql import SparkSession

uri = os.environ["MONGO_URI"]

spark = (
    SparkSession.builder
    .appName("MongoSparkConnectorTest")
    .getOrCreate()
)
df = spark.range(1).selectExpr("1 AS id", "'connector works' AS status")

df.write.format("mongodb") \
    .mode("overwrite") \
    .option("connection.uri", uri) \
    .option("database", "smart_parking") \
    .option("collection", "connector_test") \
    .save()

result = spark.read.format("mongodb") \
    .option("connection.uri", uri) \
    .option("database", "smart_parking") \
    .option("collection", "connector_test") \
    .load()

result.show()
print("MONGO_SPARK_CONNECTOR_TEST = SUCCESS")

spark.stop()
