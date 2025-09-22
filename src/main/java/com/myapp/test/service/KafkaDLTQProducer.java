package com.myapp.test.service;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import com.example.avro.OrderEvent;

@Service
public class KafkaDLTQProducer {

	private final KafkaTemplate<String, OrderEvent> kafkaTemplate;
	
	 @Autowired
	    public KafkaDLTQProducer(KafkaTemplate<String, OrderEvent> kafkaTemplate) {
	        this.kafkaTemplate = kafkaTemplate;
	    }
	 
   public void sendOrderEvent(String id, String payload) {
   	try {
       OrderEvent event = OrderEvent.newBuilder()
               .setId(id)
               .setPayload(payload)
               .build();
       kafkaTemplate.send("dlq-topic-events", id, event);
   
   }catch(Exception e) {
   	e.printStackTrace();
   }
   }
}
