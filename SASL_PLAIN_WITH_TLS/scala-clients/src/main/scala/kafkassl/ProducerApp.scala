package kafkassl

import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.serialization.StringSerializer

object ProducerApp {
  def main(args: Array[String]): Unit = {
    val topic = sys.env.getOrElse("TOPIC", "scala-ssl-verify")
    val count = sys.env.getOrElse("MESSAGE_COUNT", "5").toInt

    val props = ClientConfig.baseProps()
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.ACKS_CONFIG, "all")

    println(s"[ProducerApp] bootstrap.servers=${ClientConfig.bootstrapServers} topic=$topic")

    val producer = new KafkaProducer[String, String](props)
    try {
      (1 to count).foreach { i =>
        val value = s"scala-producer-message-$i-${System.currentTimeMillis()}"
        val record = new ProducerRecord[String, String](topic, i.toString, value)
        val metadata = producer.send(record).get()
        println(s"[ProducerApp] sent key=$i value=$value -> partition=${metadata.partition()} offset=${metadata.offset()}")
      }
      producer.flush()
      println(s"[ProducerApp] done — produced $count message(s) to '$topic'")
    } finally {
      producer.close()
    }
  }
}
