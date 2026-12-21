# Average daily consumption per house and maximum hourly consumption.
# Run with: /opt/spark/bin/spark-submit electricity_analysis.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, substring, max, min, avg, round
from pyspark.sql.types import StructType, StructField, LongType, IntegerType, StringType, DoubleType

spark = SparkSession.builder.appName("Electricity").getOrCreate()

# Same 6 columns as the Hive consumption table
schema = StructType([
    StructField("log_id", LongType()),
    StructField("house_id", IntegerType()),
    StructField("condate", StringType()),
    StructField("contime", StringType()),
    StructField("energy_reading", DoubleType()),
    StructField("flag", IntegerType()),
])

# Read every file inside the yearYYYY/monthMM/dayDD folders
readings = (spark.read
            .option("sep", "\t")
            .option("recursiveFileLookup", "true")
            .schema(schema)
            .csv("hdfs:///user/hadoopuser/electricity_project/consumption"))

# ---- Analysis 1: average daily consumption for every house ----
# The meter is cumulative, so one day's usage = highest reading - lowest reading
daily = (readings.groupBy("house_id", "condate")
         .agg((max("energy_reading") - min("energy_reading")).alias("daily_kwh")))

avg_daily = (daily.groupBy("house_id")
             .agg(round(avg("daily_kwh"), 3).alias("avg_daily_kwh"))
             .orderBy("house_id"))
avg_daily.show()

# ---- Analysis 2: maximum hourly consumption ----
# The hour is the first 2 characters of the time (HH:MM:SS)
hourly = (readings.withColumn("hour", substring("contime", 1, 2))
          .groupBy("house_id", "condate", "hour")
          .agg((max("energy_reading") - min("energy_reading")).alias("hourly_kwh")))

# Highest hour of each house
max_per_house = (hourly.groupBy("house_id")
                 .agg(round(max("hourly_kwh"), 3).alias("max_hourly_kwh"))
                 .orderBy("house_id"))
max_per_house.show()

# Single highest hour across all houses and all dates
max_overall = (hourly.orderBy(col("hourly_kwh").desc()).limit(1)
               .withColumn("hourly_kwh", round("hourly_kwh", 3)))
max_overall.show()

# Save the results to HDFS so they can be checked later
out = "hdfs:///user/hadoopuser/electricity_project/spark_output"
avg_daily.write.mode("overwrite").csv(out + "/avg_daily", header=True)
max_per_house.write.mode("overwrite").csv(out + "/max_hourly_per_house", header=True)
max_overall.write.mode("overwrite").csv(out + "/max_hourly_overall", header=True)

spark.stop()
