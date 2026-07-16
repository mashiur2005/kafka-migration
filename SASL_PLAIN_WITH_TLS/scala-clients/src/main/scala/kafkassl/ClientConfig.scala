package kafkassl

import java.io.File
import java.util.Properties

/**
 * Builds the SASL_SSL client properties shared by the producer, consumer, and
 * streams apps. Every value is overridable via environment variable so the
 * same jar can be pointed at different users/certs without a rebuild.
 */
object ClientConfig {

  private def env(name: String, default: String): String =
    sys.env.getOrElse(name, default)

  val bootstrapServers: String =
    env("BOOTSTRAP_SERVERS", "broker1:9093,broker2:9093,broker3:9093,broker4:9093,broker5:9093")

  private val saslUsername = env("KAFKA_SASL_USERNAME", "admin")
  private val saslPassword = env("KAFKA_SASL_PASSWORD", "admin-secret")

  private val truststoreLocation = env("SSL_TRUSTSTORE_LOCATION", "ssl/kafka.truststore.p12")
  private val truststorePassword = env("SSL_TRUSTSTORE_PASSWORD", "kafka123")

  // Auto-detected: generate-client-cert.sh writes this file. Override or unset
  // SSL_KEYSTORE_LOCATION to a blank value to test without a client cert.
  private val keystoreLocation = sys.env.getOrElse("SSL_KEYSTORE_LOCATION", "ssl/kafka-client.keystore.p12")
  private val keystorePassword = env("SSL_KEYSTORE_PASSWORD", "kafka123")
  private val keyPassword = env("SSL_KEY_PASSWORD", "kafka123")

  def baseProps(): Properties = {
    val props = new Properties()
    props.put("bootstrap.servers", bootstrapServers)
    props.put("security.protocol", "SASL_SSL")
    props.put("sasl.mechanism", "PLAIN")
    props.put(
      "sasl.jaas.config",
      s"""org.apache.kafka.common.security.plain.PlainLoginModule required username="$saslUsername" password="$saslPassword";"""
    )
    props.put("ssl.truststore.type", "PKCS12")
    props.put("ssl.truststore.location", truststoreLocation)
    props.put("ssl.truststore.password", truststorePassword)

    // Client cert is optional: the cluster's `ssl.client.auth=required` setting
    // is currently a no-op on the SASL_SSL listener (Kafka only applies it to
    // plain SSL listeners), but we still present one when available so this
    // also validates as a proper mutual-TLS client.
    if (keystoreLocation.nonEmpty && new File(keystoreLocation).exists()) {
      props.put("ssl.keystore.type", "PKCS12")
      props.put("ssl.keystore.location", keystoreLocation)
      props.put("ssl.keystore.password", keystorePassword)
      props.put("ssl.key.password", keyPassword)
      println(s"[ClientConfig] Using client keystore: $keystoreLocation")
    } else {
      println("[ClientConfig] No client keystore found — connecting with truststore only")
    }

    props
  }
}
