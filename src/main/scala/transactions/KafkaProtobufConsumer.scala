package transactions

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.protobuf.functions.from_protobuf

object KafkaProtobufConsumer {

  def run(spark: SparkSession, topic: String): Unit = {

    import spark.implicits._

    val descriptorFile = "user-events.desc"
    val messageType = "UserEvent"

    println(" Starting Kafka Consumer (Protobuf)...")

    val kafkaDF = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", topic)
      .option("startingOffsets", "latest")
      .load()

    // Decode
    val decoded = kafkaDF
      .selectExpr("CAST(value AS BINARY) AS value")
      .select(
        from_protobuf(col("value"), messageType, descriptorFile).alias("event")
      )
      .select("event.*")
      .filter(col("userId").isNotNull)          // handle malformed
      .filter(col("action").isNotNull)

    // -----------------------------
    // Count events per action
    // -----------------------------
    val actionCounts = decoded
      .groupBy("action")
      .count()

    // -----------------------------
    // Top 5 users by value
    // -----------------------------
    val topUsers = decoded
      .groupBy("userId")
      .agg(sum("value").alias("totalValue"))
      .orderBy(desc("totalValue"))
      .limit(5)

    // -----------------------------
    // Output both results
    // -----------------------------
    val query1 = actionCounts.writeStream
      .format("console")
      .outputMode("complete")
      .trigger(org.apache.spark.sql.streaming.Trigger.Once())
      .option("truncate", false)
      .option("checkpointLocation", "checkpoint/action-counts")
      .start()

    val query2 = topUsers.writeStream
      .format("console")
      .outputMode("complete")
      .trigger(org.apache.spark.sql.streaming.Trigger.Once())
      .option("truncate", false)
      .option("checkpointLocation", "checkpoint/top-users")
      .start()

    query1.awaitTermination()
    query2.awaitTermination()
  }
}
