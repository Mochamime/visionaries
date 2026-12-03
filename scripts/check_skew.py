#Problem Skew Check
# from pyspark.sql import SparkSession
# from pyspark.sql import functions as F

# spark = SparkSession.builder.appName("check-skew").getOrCreate()
# df = spark.read.format("delta").load("/opt/workspace/lakehouse/silver/silver_crm_events")
# total = df.count()
# df.groupBy("client_id").count().orderBy(F.desc("count")).show(5)
# print(f"TOTAL: {total}")
# df.select("event_type", "payload_raw").distinct().show(10, truncate=False)
# spark.stop()

##+------------+-----+
#|   client_id|count|
#+------------+-----+
#|VIP_CORP_001| 1360|
#|    CLI_0231|   12|
#|    CLI_0090|   12|
#|    CLI_0242|   11|
#|    CLI_0052|   11|
#+------------+-----+
#only showing top 5 rows

# from pyspark.sql import SparkSession
# from pyspark.sql import functions as F

# spark = SparkSession.builder.appName("check-skew").getOrCreate()
# df = spark.read.format("delta").load("/opt/workspace/lakehouse/silver/silver_crm_events")

# # По одному примеру payload для каждого типа события
# for et in ["page_view", "support_ticket", "contract_renewal", "api_call", "meeting_logged"]:
#     print("=" * 20, et)
#     df.filter(F.col("event_type") == et).select("payload_raw").show(1, truncate=False)

# spark.stop()

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("check-payload").getOrCreate()
df = spark.read.format("delta").load("/opt/workspace/lakehouse/silver/silver_crm_events")
df.filter(F.col("event_type") == "page_view").select("payload_raw").show(1, truncate=False)
spark.stop()