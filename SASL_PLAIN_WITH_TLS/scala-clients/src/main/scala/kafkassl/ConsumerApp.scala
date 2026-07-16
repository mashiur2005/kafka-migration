package kafkassl

import org.apache.kafka.clients.consumer.{ConsumerConfig, KafkaConsumer}
import org.apache.kafka.common.serialization.StringDeserializer

import java.time.Duration
import java.util.Collections
import scala.jdk.CollectionConverters._

object ConsumerApp {
  def main(args: Array[String]): Unit = {
    val topic = sys.env.getOrElse("TOPIC", "scala-ssl-verify")
    val groupId = sys.env.getOrElse("GROUP_ID", "scala-ssl-verify-group")
    val maxMessages = sys.env.getOrElse("MAX_MESSAGES", "5").toInt
    val timeoutMs = sys.env.getOrElse("TIMEOUT_MS", "30000").toLong

    val props = ClientConfig.baseProps()
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, classOf[StringDeserializer].getName)
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, classOf[StringDeserializer].getName)
    props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId)
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")

    println(s"[ConsumerApp] bootstrap.servers=${ClientConfig.bootstrapServers} topic=$topic group=$groupId")

    val consumer = new KafkaConsumer[String, String](props)
    try {
      consumer.subscribe(Collections.singletonList(topic))
      var received = 0
      val deadline = System.currentTimeMillis() + timeoutMs
      while (received < maxMessages && System.currentTimeMillis() < deadline) {
        val records = consumer.poll(Duration.ofMillis(1000))
        records.asScala.foreach { record =>
          println(s"[ConsumerApp] received partition=${record.partition()} offset=${record.offset()} key=${record.key()} value=${record.value()}")
          received += 1
        }
      }
      println(s"[ConsumerApp] done — received $received message(s) from '$topic'")
    } finally {
      consumer.close()
    }
  }
}
