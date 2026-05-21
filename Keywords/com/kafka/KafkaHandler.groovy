package com.kafka

import com.kms.katalon.core.annotation.Keyword
import org.apache.kafka.clients.consumer.KafkaConsumer
import java.time.Duration
import java.util.Properties

public class KafkaHandler {
	
	@Keyword
	public String consumeMessage(String topic, String bootstrapServers) {
		Properties props = new Properties()
		props.put("bootstrap.servers", bootstrapServers)
		props.put("group.id", "katalon-consumer-group")
		props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer")
		props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer")
		
		
		KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)
		consumer.subscribe(Collections.singletonList(topic))
		
		
		def records = consumer.poll(Duration.ofSeconds(5))
		String result = ""
		
		for (record in records) {
			result = record.value()
		}
		
		consumer.close()
		return result
	}
}