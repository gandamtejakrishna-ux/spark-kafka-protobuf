import org.apache.spark.sql.SparkSession
import transactions.{KafkaProtobufConsumer, KafkaProtobufProducer}

object Main {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("Exercise5-Kafka-Protobuf")
      .master("local[*]")
      .getOrCreate()

    if (args.contains("--produce")) {
      println("Starting Kafka Producer (Protobuf)...")
      KafkaProtobufProducer.run(spark, "user-events")

      // DO NOT CALL spark.stop() → run() never returns for streaming jobs.
      return
    }

    if (args.contains("--consume")) {
      println("Starting Kafka Consumer (Protobuf)...")
      KafkaProtobufConsumer.run(spark, "user-events")
      return
    }

    println(
      """
        | Invalid command
        |
        |Usage:
        |
        |  sbt "run --produce"   → start producer
        |  sbt "run --consume"   → start consumer
        |
        |""".stripMargin)
  }
}
