package com.myapp.test.service;

import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.stereotype.Service;

import com.example.avro.OrderEvent;

@Service
public class KafkaProducerService {
	 private final KafkaTemplate<String, OrderEvent> kafkaTemplate;
	
	 @Autowired
	    public KafkaProducerService(KafkaTemplate<String, OrderEvent> kafkaTemplate) {
	        this.kafkaTemplate = kafkaTemplate;
	    }
    public void sendOrderEvent(String id, String payload) {
    	try {
        OrderEvent event = OrderEvent.newBuilder()
                .setId(id)
                .setPayload(payload)
                .build();
        kafkaTemplate.send("order-events", id, event);
    
    }catch(Exception e) {
    	e.printStackTrace();
    }
    }
}
