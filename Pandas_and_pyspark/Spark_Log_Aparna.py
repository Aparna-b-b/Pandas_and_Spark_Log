# Databricks notebook source
#Read the file 
df=spark.read.text("/Workspace/Users/aparna.b.b@coditas.com/hotel_log_file.log")
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Extract metadata and JSON
df1 = df.select(
    regexp_extract("value", r"property_id=(\d+)", 1).alias("property_id"),
    regexp_extract("value", r"room_number=(\d+)", 1).alias("room_number"),
    regexp_extract("value",  r'(\{".*":*)', 1).alias("json_part")
)


# COMMAND ----------

from pyspark.sql.functions import when, expr, regexp_replace
from pyspark.sql.functions import regexp_replace, col

df2 = df1.withColumn(
    "clean_json",
    regexp_replace(col("json_part"), r'\\"', '"') 
)

# replace Python-style None with JSON null
df2 = df2.withColumn(
    "clean_json",
    regexp_replace(col("clean_json"), r'\bNone\b', 'null')
)


#  fix unbalanced braces (add closing brace if missing)
df2 = df2.withColumn(
    "clean_json",
    when(
        col("clean_json").isNotNull(),
        expr("""
            CASE 
                WHEN (length(clean_json) - length(regexp_replace(clean_json, '\\\\{', ''))) 
                     > (length(clean_json) - length(regexp_replace(clean_json, '\\\\}', '')))
                THEN concat(
                        clean_json,
                        repeat(
                            '}',
                            (length(clean_json) - length(regexp_replace(clean_json, '\\\\{', '')))
                            -
                            (length(clean_json) - length(regexp_replace(clean_json, '\\\\}', '')))
                        )
                     )
                ELSE clean_json
            END
        """)
    )
)
display(df2)

# COMMAND ----------

df3 = df2.withColumn(
    "clean_json",
    regexp_replace(
        col("clean_json"),
        r'":\s*"\{',
        '": {'
    )
)

df3 = df3.withColumn(
    "clean_json",
    regexp_replace(
        col("clean_json"),
        r'\}"',
        '}'
    )
)
display(df3)

# COMMAND ----------

df3=df3.drop(col('json_part'))

# COMMAND ----------

def mapper(df):   
    flag = False
    for c in df.columns:
        if dict(df.dtypes)[c] == "string": 
            parsed = from_json(col(c), MapType(StringType(), StringType()))
            total = df.filter(col(c).isNotNull()).count()
            valid = df.filter(parsed.isNotNull()).count()

            if total > 0 and valid == total:
                df = df.withColumn(c, parsed)
                flag = True
    
    return df, flag


# COMMAND ----------

def flatten_json(df):
    map_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, MapType)]
    for c in map_cols:
        keys = df.selectExpr(f"explode(map_keys({c})) as key").distinct().collect()
        for k in keys:
            df = df.withColumn(f"{c}_{k['key']}", col(c)[k['key']])
        df = df.drop(c)
        
    return df

# COMMAND ----------

from pyspark.sql.functions import when, col

temp_df = df3
while True:
    temp_df, flag = mapper(temp_df)
    map_cols = [f.name for f in temp_df.schema.fields if isinstance(f.dataType, MapType)]
    if not map_cols:
        break
    temp_df = flatten_json(temp_df)

temp_df = temp_df.replace("null", None)
temp_df.display()

# COMMAND ----------

from pyspark.sql.functions import expr

def generalized_typecast(df):
    for c, t in df.dtypes:
        if t == "string":
            if df.filter(expr(f"try_cast({c} as int) IS NOT NULL")).limit(1).count() > 0:
                df = df.withColumn(c, expr(f"try_cast({c} as int)"))
            elif df.filter(expr(f"try_cast({c} as boolean) IS NOT NULL")).limit(1).count() > 0:
                df = df.withColumn(c, expr(f"try_cast({c} as boolean)"))
            elif df.filter(expr(f"try_cast({c} as double) IS NOT NULL")).limit(1).count() > 0:
                df = df.withColumn(c, expr(f"try_cast({c} as double)"))
            elif df.filter(expr(f"try_cast({c} as timestamp) IS NOT NULL")).limit(1).count() > 0:
                df = df.withColumn(c, expr(f"try_cast({c} as timestamp)"))

    return df

# COMMAND ----------

temp_df1=temp_df
temp_df1=generalized_typecast(temp_df1)
temp_df1.printSchema()
temp_df1.display()

# COMMAND ----------

# MAGIC %md
# MAGIC Store the flattened data as a Delta table

# COMMAND ----------

temp_df1.write.format("delta").mode("overwrite").saveAsTable("iot_logs")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from iot_logs where clean_json_feature='AC';

# COMMAND ----------

# MAGIC %md
# MAGIC Count the number of operations performed for each feature

# COMMAND ----------

iot_logs = spark.table("iot_logs")
from pyspark.sql.functions import count, avg, sum, col

# COMMAND ----------

iot_logs.groupBy("clean_json_feature") \
        .agg(count("*").alias("total_operations")) \
        .show()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 
# MAGIC clean_json_feature,
# MAGIC COUNT(*) AS total_operations
# MAGIC FROM iot_logs
# MAGIC GROUP BY clean_json_feature

# COMMAND ----------

# MAGIC %md
# MAGIC Identify the most frequently used feature.

# COMMAND ----------

iot_logs.groupBy("clean_json_feature") \
        .agg(count("*").alias("usage_count")) \
        .orderBy(col("usage_count").desc()) \
        .limit(1) \
        .show()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     clean_json_feature,
# MAGIC     COUNT(*) AS usage_count
# MAGIC FROM iot_logs
# MAGIC GROUP BY clean_json_feature
# MAGIC ORDER BY usage_count DESC
# MAGIC LIMIT 1

# COMMAND ----------

# MAGIC %md
# MAGIC Determine the average intensity for light adjustments

# COMMAND ----------

iot_logs.filter(col("clean_json_feature") == "Lights").agg(
avg("clean_json_value_details_intensity").alias("avg_intensity")).show()

# COMMAND ----------

# MAGIC %md
# MAGIC Count the number of times the TV channel was changed.
# MAGIC

# COMMAND ----------

import pyspark.sql.functions as F
from pyspark.sql.window import Window

w = Window.partitionBy("clean_json_guest_id").orderBy("clean_json_timestamp")

iot_logs.filter(F.col("clean_json_feature") == "TV")\
    .withColumn("prev_channel", F.lag("clean_json_value_Request_details_channel",1).over(w))\
        .withColumn("count",F.when((F.col("clean_json_value_Request_details_channel") != F.col("prev_channel")) & (F.col("clean_json_value_Request_details_channel") != "null"), 1).otherwise(0))\
            .agg(F.sum("count"))\
                .display()


# COMMAND ----------

# MAGIC %md
# MAGIC Calculate the top and bottom channels & ott services based on the average minutes it is watched by a guest.

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import col, lead, unix_timestamp, avg

w = Window.partitionBy("clean_json_guest_id","clean_json_feature").orderBy("clean_json_timestamp")
tv_df = ( iot_logs.filter(col("clean_json_feature") == "TV")
    .withColumn("next_timestamp",lead("clean_json_timestamp").over(w)))
tv_df = tv_df.withColumn("duration_minutes",
    (unix_timestamp("next_timestamp") - unix_timestamp("clean_json_timestamp"))/60)
tv_df = tv_df.filter((col("duration_minutes").isNotNull())&
 (col("clean_json_value_Request_details_channel").isNotNull()))

tv_avg = (
    tv_df.groupBy("clean_json_value_Request_details_channel")
    .agg(avg("duration_minutes").alias("avg_minutes"))
    .withColumnRenamed("clean_json_value_Request_details_channel","platform"))

result = tv_avg
result.orderBy(col("avg_minutes").desc()).show()

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import col, lead, unix_timestamp, avg

w = Window.partitionBy("clean_json_guest_id","clean_json_feature").orderBy("clean_json_timestamp")
ott_df = (iot_logs.filter(col("clean_json_feature") == "OTT-Service")
    .withColumn("next_timestamp", lead("clean_json_timestamp").over(w)))
ott_df = ott_df.withColumn(
"duration_minutes",(unix_timestamp("next_timestamp") - unix_timestamp("clean_json_timestamp"))/60)
ott_df = ott_df.filter((col("duration_minutes").isNotNull())&(col("clean_json_value_REquest_details_app").isNotNull()))
ott_avg = (
    ott_df.groupBy("clean_json_value_Request_details_app")
    .agg(avg("duration_minutes").alias("avg_minutes"))
    .withColumnRenamed("clean_json_value_Request_details_app","platform"))
result = ott_avg
result.orderBy(col("avg_minutes").desc()).show()

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import col, lead, unix_timestamp, avg

w = Window.partitionBy("clean_json_guest_id","clean_json_feature").orderBy("clean_json_timestamp")
tv_df = (
    iot_logs.filter(col("clean_json_feature") == "TV")
    .withColumn(
        "next_timestamp",lead("clean_json_timestamp").over(w)))
tv_df = tv_df.withColumn(
    "duration_minutes",
    (unix_timestamp("next_timestamp") - unix_timestamp("clean_json_timestamp"))/60
)
tv_df = tv_df.filter((col("duration_minutes").isNotNull())&
(col("clean_json_value_Request_details_channel").isNotNull()))

tv_avg = (
    tv_df.groupBy("clean_json_value_Request_details_channel")
    .agg(avg("duration_minutes").alias("avg_minutes"))
    .withColumnRenamed("clean_json_value_Request_details_channel","platform"))
ott_df = (iot_logs.filter(col("clean_json_feature") == "OTT-Service")
    .withColumn("next_timestamp", lead("clean_json_timestamp").over(w)))

ott_df = ott_df.withColumn("duration_minutes",
    (unix_timestamp("next_timestamp") - unix_timestamp("clean_json_timestamp"))/60)

ott_df = ott_df.filter((col("duration_minutes").isNotNull())&
                       (col("clean_json_value_REquest_details_app").isNotNull()))

ott_avg = (
    ott_df.groupBy("clean_json_value_Request_details_app")
    .agg(avg("duration_minutes").alias("avg_minutes"))
    .withColumnRenamed( "clean_json_value_Request_details_app","platform"))
result = tv_avg.unionByName(ott_avg)
result.orderBy(col("avg_minutes").desc()).show()

# COMMAND ----------

# MAGIC %md
# MAGIC Find the peak usage hours for the AC feature based on the timestamp.
# MAGIC

# COMMAND ----------

ac_sessions.select("start_time","end_time","overlap_minutes","hour").show(20,False)

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.window import Window
from pyspark.sql.functions import when, min
ac_df = iot_logs.filter(col("clean_json_feature") == "AC")
w = Window.partitionBy("property_id","room_number").orderBy("clean_json_timestamp")

ac_df = ac_df.withColumn(
    "prev_status",
    lag("clean_json_value_details_status").over(w))
ac_df = ac_df.withColumn(
    "off_time",
    when(col("clean_json_value_details_status") == "off", col("clean_json_timestamp")))

w_forward = Window.partitionBy("property_id","room_number") \
                  .orderBy("clean_json_timestamp") \
                  .rowsBetween(0, Window.unboundedFollowing)
ac_df = ac_df.withColumn(
    "next_off_time",
    min("off_time").over(w_forward))
ac_sessions = ac_df.filter(
    (col("clean_json_value_details_status") == "on") &
    (col("prev_status").isNull() | (col("prev_status") != "on")) &
    col("next_off_time").isNotNull()).select(
    col("clean_json_timestamp").alias("start_time"),
    col("next_off_time").alias("end_time"), "property_id", "room_number")
ac_sessions = ac_sessions.withColumn("hour",
    explode(sequence(hour("start_time"), hour("end_time"))))
ac_sessions = ac_sessions.withColumn(
    "hour_start",
    expr("to_timestamp(concat(date(start_time),' ',hour,':00:00'))")).withColumn(
    "hour_end",
    expr("hour_start + interval 1 hour"))
ac_sessions = ac_sessions.withColumn(
    "overlap_minutes",
    (unix_timestamp(least(col("end_time"), col("hour_end"))) -
    unix_timestamp(greatest(col("start_time"), col("hour_start")))) / 60)
peak_hours =(
    ac_sessions.groupBy("hour")
    .agg(sum("overlap_minutes").alias("total_usage_minutes"))
    .orderBy(col("total_usage_minutes").desc()))
peak_hours.show()