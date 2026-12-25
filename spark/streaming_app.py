# Write your streaming app code here

## adapted from previous lab

from pyspark.sql.functions import col, from_json, when, to_json, struct, window, session_window
from pyspark.sql import SparkSession
from schema import event_schema

def main():
    """
    Main entry point of the Spark Streaming application.
    """
    spark = (
    SparkSession.builder
    .appName("Advanced Spark Structured Streaming App")
    .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN") # I add this to reduce the amount of log output for clarity


    kafka_servers = "kafka:29092"
    kafka_raw_topic = "raw_topic"

    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_servers)
        .option("subscribe", kafka_raw_topic)
        .option("startingOffsets", "earliest")
        .load()
    )

    parsed = (
        raw.select(col("value").cast("string").alias("raw_value"))
        .withColumn("data", from_json(col("raw_value"), event_schema))
        .select("raw_value", "data.*")
    )


    parsed.printSchema()

    checked = parsed.withColumn(
        "reason",
        when(col("device_id").isNull() & col("event_time").isNull(), "malformed_or_wrong_structure")
        .when(col("device_id").isNull(), "missing_device_id")
        .when(col("device_id").cast("string") == "", "invalid_device_id")
        .when(col("event_time").isNull(), "missing_event_time")
        .when(col("event_time").cast("timestamp").isNull(), "bad_event_time")
        .when(col("temperature").isNull(), "missing_temperature")
        .when(col("temperature").cast("double").isNull(), "bad_temperature")
        .when(col("temperature").cast("double") < -30, "temperature_out_of_range")
        .when(col("country").isNull(), "missing_country")
        .when(col("country").cast("string") == "", "invalid_country")
        .when(col("country").cast("int").isNotNull(), "invalid_country")  
    )

    # if there is a reason, it means the record is invalid, otherwise it is valid
    valid = checked.filter(col("reason").isNull())
    invalid = checked.filter(col("reason").isNotNull()) 

    invalid_query = (
        invalid.select(to_json(struct("raw_value", "reason")).alias("value"))
        .writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_servers)
        .option("topic", "invalid_topic")
        .option("checkpointLocation", "/tmp/checkpoints/invalid")
        .start()
    )  

    # valid_query = (
    #     valid.writeStream
    #     .outputMode("append")
    #     .format("console")
    #     .start()    
    # )

    events = (
        valid.withColumn("event_ts", col("event_time").cast("timestamp"))
        .withWatermark("event_ts", "10 minutes")
    )

    tumbling = (
        events.groupBy(window("event_ts", "5 minutes"), "device_id")
        .count()
    )

    sliding = (
        events.groupBy(window("event_ts", "5 minutes", "1 minutes"), "device_id")
        .count()
    )

    session = (
        events.groupBy(session_window("event_ts", "2 minutes"), "device_id")
        .count()
    )

    tumbling_query = (
        tumbling.writeStream
        .outputMode("append")
        .format("console")
        .option("truncate", False)
        .option("checkpointLocation", "/tmp/checkpoints/tumbling")
        .start()
    )

    sliding_query = (
        sliding.writeStream
        .outputMode("update")
        .format("console")
        .option("truncate", False)
        .option("checkpointLocation", "/tmp/checkpoints/sliding")
        .start()
    )

    session_query = (
        session.writeStream
        .outputMode("append")   
        .format("console")
        .option("truncate", False)
        .option("checkpointLocation", "/tmp/checkpoints/session")
        .start()
    )

    spark.streams.awaitAnyTermination()

    spark.stop()

if __name__ == "__main__":
    main()