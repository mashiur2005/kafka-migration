package kafkassl

import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.streams.KafkaStreams
import org.apache.kafka.streams.scala.StreamsBuilder
import org.apache.kafka.streams.scala.kstream._
import org.apache.kafka.streams.scala.serialization.Serdes._
import org.apache.kafka.streams.StreamsConfig

object StreamsApp {
  def main(args: Array[String]): Unit = {
    val inputTopic = sys.env.getOrElse("INPUT_TOPIC", "scala-ssl-verify")
    val outputTopic = sys.env.getOrElse("OUTPUT_TOPIC", "scala-ssl-verify-upper")
    val applicationId = sys.env.getOrElse("APPLICATION_ID", "scala-ssl-verify-streams")

    val props = ClientConfig.baseProps()
    props.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId)
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")

    println(s"[StreamsApp] bootstrap.servers=${ClientConfig.bootstrapServers} $inputTopic -> $outputTopic (uppercase)")

    implicit val consumed: Consumed[String, String] = Consumed.`with`[String, String]
    implicit val produced: Produced[String, String] = Produced.`with`[String, String]

    val builder = new StreamsBuilder()
    val source: KStream[String, String] = builder.stream[String, String](inputTopic)
    source.mapValues(value => value.toUpperCase).to(outputTopic)

    val streams = new KafkaStreams(builder.build(), props)

    sys.addShutdownHook {
      println("[StreamsApp] shutting down...")
      streams.close()
    }

    streams.setStateListener { (newState, oldState) =>
      println(s"[StreamsApp] state: $oldState -> $newState")
    }

    streams.start()
    println("[StreamsApp] running — press Ctrl+C to stop")

    // Keep the JVM alive; the shutdown hook handles a clean close.
    Thread.currentThread().join()
  }
}
