# Databricks notebook source
from pyspark.sql.functions import to_timestamp
from pyspark.sql.types import *
from pyspark.sql import functions as F
from pyspark.sql.functions import to_timestamp, col, current_timestamp, expr
from pyspark.sql.types import TimestampType

# COMMAND ----------

silver = spark.read.table('NY_trip_bronze')




# COMMAND ----------

#ry casting 
silver = silver.withColumn("pickup_date", expr("try_cast(tpep_pickup_datetime as timestamp)")).withColumn("dropoff_date", expr("try_cast(tpep_dropoff_datetime as timestamp)")).drop('tpep_dropoff_datetime','tpep_pickup_datetime)

# COMMAND ----------

silver.show(5)

# COMMAND ----------

max_date = silver.agg(spark_max("tpep_pickup_datetime)).collect()[0][0]
silver = silver.filter("tpep_pickup_datetime") > F.date_sub(F.lit(max_date, 5))

silver.column

# COMMAND ----------

silver = silver.filter(col('dropoff_date').isNotNull()).filter(col('pickup_date').isNotNull()).filter(col("dropoff_date") > F.col("pickup_date"))

# COMMAND ----------

silver = silver.filter(col('passenger_count').between(1,6)).filter(col('trip_distance').between (1, 100)).filter((col('fare_amount') > 0)  & (col('fare_amount') < col('total_amount'))).filter(col('trip_distance').between(0.5,100)).filter((col("total_amount") > 0) & (col('total_amount') < 500))

# COMMAND ----------

#fixing GPS FOR NY

# COMMAND ----------

silver = silver.filter((col("dropoff_latitude") != 0) & (col("dropoff_longitude") != 0) & (col("pickup_latitude") != 0) & (col("pickup_longitude") != 0))



# COMMAND ----------

silver = silver.dropDuplicates(subset=['pickup_date','dropoff_date','VendorID'])

# COMMAND ----------

silver = silver.withColumn("trip_duration", F.round((col('dropoff_date').cast('long') - col('pickup_date').cast('long')).cast('long')/60 , 2 ))

# COMMAND ----------
silver.createOrReplaceTempview("temp_silv")
spark.sql("""CREATE TABLE IF NOT EXISTS silver_ny
USING DELTA
PARTITION BY (pickup_date)
AS select * from temp_silv limit 0 """)


spark.sql("""
MERGE into silver_ny as tgt using temp_silv as src
on tgt.pickup_date = src.pickup_date AND tgt.dropoff_date = src.dropoff_date
AND tgt.VendorId = src.VendorId
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

# COMMAND ----------

