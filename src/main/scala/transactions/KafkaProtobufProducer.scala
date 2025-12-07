package transactions

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.protobuf.functions.to_protobuf

object KafkaProtobufProducer {

  def run(spark: SparkSession, topic: String): Unit = {

    import spark.implicits._

    println("Starting Kafka Producer (Protobuf)...")

    // Path to your generated descriptor file (adjust to full path if needed)
    val descriptorFile = "user-events.desc"   //  ensure this file exists at runtime

    // streaming source: generate rows
    val eventsDF = spark.readStream
      .format("rate")
      .option("rowsPerSecond", 0.2) // one row every 5 sec
      .load()
      .withColumn("userId", concat(lit("user_"), $"value"))           // create userId
      .withColumn("action", when($"value" % 2 === 0, lit("click")).otherwise(lit("purchase")))
      .withColumn("value", ($"value" * 10).cast("double"))

    // IMPORTANT: produce both key and protobuf value in the same select
    val protoDF = eventsDF.select(
      col("userId").as("key"), // keep key as a column
      to_protobuf(
        struct(                 // struct must contain Column expressions
          col("userId"),
          col("action"),
          col("value")
        ),
        "UserEvent",            // message name inside the .proto (exact)
        descriptorFile
      ).alias("value")         // protobuf binary column for Kafka
    )

    // write to Kafka (streaming)
    val query = protoDF
      .selectExpr("CAST(key AS STRING) as key", "CAST(value AS BINARY) as value")
      .writeStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("topic", topic)
      .option("checkpointLocation", "checkpoint/protobuf-producer")
      .start()

    query.awaitTermination()
  }
}
