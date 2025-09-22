package com.myapp.test.service;

import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties.AckMode;

import com.example.avro.OrderEvent;

import io.confluent.kafka.serializers.AbstractKafkaAvroSerDeConfig;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;

@Configuration
public class MyConfiguration {
	
	@Bean
	public ProducerFactory<String, OrderEvent> producerFactory() {
	    Map<String, Object> configProps = new HashMap();
	    configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
	    configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, org.apache.kafka.common.serialization.StringSerializer.class);
	    configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, io.confluent.kafka.serializers.KafkaAvroSerializer.class);
	    configProps.put("schema.registry.url", "http://localhost:8081");
	    return new DefaultKafkaProducerFactory(configProps);
	}

	@Bean
	public KafkaTemplate<String, OrderEvent> kafkaTemplate() {
	    return new KafkaTemplate<>(producerFactory());
	}
	
	@Bean
	public ConsumerFactory<String, OrderEvent> consumerFactory() {
	    Map<String, Object> props = new HashMap<>();
	    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
	    props.put(ConsumerConfig.GROUP_ID_CONFIG, "order-event-consumer-group");
	    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, org.apache.kafka.common.serialization.StringDeserializer.class);
	    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, io.confluent.kafka.serializers.KafkaAvroDeserializer.class);
	    props.put("schema.registry.url", "http://localhost:8081");
	    props.put("specific.avro.reader", true);
	   props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
	    return new DefaultKafkaConsumerFactory(props);
	}

	@Bean
	public ConcurrentKafkaListenerContainerFactory<String, OrderEvent> kafkaListenerContainerFactory() {
	    ConcurrentKafkaListenerContainerFactory<String, OrderEvent> factory = new ConcurrentKafkaListenerContainerFactory<>();
	    factory.setConsumerFactory(consumerFactory());
	    factory.getContainerProperties().setAckMode(AckMode.MANUAL_IMMEDIATE);
	    return factory;
	}
	
	/*@Bean
    public KStream<String, String> kStream(StreamsBuilder streamsBuilder) {
        // Read from input topic
        KStream<String, String> stream = streamsBuilder.stream("orders-events");

        // Example processing: filter only orders containing "COD"
        stream.filter((key, value) -> value.contains("COD"))
              .mapValues(value -> "Cash-On-delivery-" + value)   // simple transformation
              .to("order-events-output"); // write to output topic
        return stream;
    }*/
    
	/*@Bean
	public Map<String, String> serdeConfig() {
	    Map<String, String> serdeConfig = new HashMap<>();
	    serdeConfig.put(AbstractKafkaAvroSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, "http://localhost:8081");
	    return serdeConfig;
	}
	
	@Bean
	public KStream<String, OrderEvent> kStream(StreamsBuilder builder) {
	    Map<String, String> serdeConfig = Map.of(
	        AbstractKafkaAvroSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, "http://localhost:8081"
	    );

	    SpecificAvroSerde<OrderEvent> valueSerde = new SpecificAvroSerde<>();
	    valueSerde.configure(serdeConfig, false);

	    KStream<String, OrderEvent> stream = builder.stream("orders-raw", Consumed.with(Serdes.String(), valueSerde));

	    stream.filter((k, v) -> v.getPayload().toString().contains("COD"))
	          .mapValues(v -> {
	              v.setPayload("Cash-On-delivery-" + v.getPayload());
	              return v;
	          })
	          .to("order-events-output", Produced.with(Serdes.String(), valueSerde));

	    return stream;
	}*/
	
	@Bean
	public KStream<String, OrderEvent> kStream(StreamsBuilder builder) {
//	    KStream<String, OrderEvent> stream = builder.stream("order-events");
//
//	    stream.peek((k, v) -> System.out.println("Incoming: " + v))
//	          .filter((k, v) -> v.getPayload().toString().contains("COD"))
//	          .mapValues(v -> new OrderEvent(v.getId(), "Cash-On-delivery-" + v.getPayload()))
//	          .peek((k, v) -> System.out.println("Outgoing: " + v))
//	          .to("order-events-output");
//
//	    return stream;
		Map<String, String> serdeConfig = Map.of(
		        AbstractKafkaAvroSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, "http://localhost:8081"
		    );
		Serde<String> stringSerde = Serdes.String();

	    // Value = Specific Avro
	    SpecificAvroSerde<OrderEvent> orderEventSerde = new SpecificAvroSerde<>();
	    orderEventSerde.configure(serdeConfig, false); // `false` → value

	    KStream<String, OrderEvent> stream = builder.stream(
	        "order-events",
	        Consumed.with(stringSerde, orderEventSerde)   // ✅ explicit serdes
	    );

//	    stream.peek((k, v) -> System.out.println("Incoming: " + v))
//	          .filter((k, v) -> v.getPayload().toString().contains("COD"))
//	          .mapValues(v -> new OrderEvent(v.getId(), "Cash-On-delivery-" + v.getPayload()))
//	          .peek((k, v) -> System.out.println("Outgoing: " + v))
//	          .to("order-events-output", Produced.with(stringSerde, orderEventSerde));

	    KStream<String, OrderEvent>[] branches = stream.branch(
	            (k, v) -> v.getPayload().toString().contains("COD"),     // branch[0]
	            (k, v) -> true                                           // branch[1]
	        );
	        branches[0].to("order-events-output", Produced.with(Serdes.String(), orderEventSerde));
	        branches[1].to("order-events-prepaid", Produced.with(Serdes.String(), orderEventSerde));

	    return stream;
	}
}
