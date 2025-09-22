package com.myapp.test.service;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.retry.annotation.Backoff;
import org.springframework.retry.annotation.Recover;
import org.springframework.retry.annotation.Retryable;
import org.springframework.stereotype.Service;

import com.example.avro.OrderEvent;
import com.fasterxml.jackson.databind.ObjectMapper;

@Service
public class KafkaConsumer {
	
	@Autowired
	KafkaDLTQProducer dltQproducer;
	
	@Autowired
    private ObjectMapper mapper;

	 private int attemptCount = 0;
		//@Retryable(value= {Exception.class}, backoff = @Backoff(delay = 1000L, maxDelay = 30000L))
	    @KafkaListener(topics = "order-events-output", groupId = "order-event-consumer-group", containerFactory = "kafkaListenerContainerFactory")
	    public void consume(OrderEvent orderEvent, Acknowledgment acknowledgment) throws Exception {
	        System.out.println("Received OrderEvent: " + orderEvent);
	        // Add your processing logic here
	       
	       String payload =  (String)orderEvent.getPayload().toString();
	       System.out.println("message consumed "+payload);
	  
	   		System.out.println("Attempting operation... (Attempt " + attemptCount + ")");
	   
	       if(payload.contains("error")){
	    	   throw new Exception("consumer can not process!!!!!!");
	       }else {
	    	   acknowledgment.acknowledge();
	       }

	    }
	    
	    @KafkaListener(topics = "order-events-prepaid", groupId = "order-event-consumer-group", containerFactory = "kafkaListenerContainerFactory")
	    public void consume2(OrderEvent orderEvent, Acknowledgment acknowledgment) throws Exception {
	        System.out.println("Received OrderEvent: " + orderEvent);
	        // Add your processing logic here
	       
	       String payload =  (String)orderEvent.getPayload().toString();
	       System.out.println("message consumed "+payload);
	  
	   		System.out.println("Attempting operation... (Attempt " + attemptCount + ")");
	   
	       if(payload.contains("error")){
	    	   throw new Exception("consumer can not process!!!!!!");
	       }else {
	    	   acknowledgment.acknowledge();
	       }

	    }
	
		@Recover
	    public void recover(Exception e, OrderEvent orderEvent) {
	        System.err.println("All retry attempts failed. Recovering from: " + e.getMessage());
	        System.err.println("sending to dLQ");
	       
	        try {
	        	dltQproducer.sendOrderEvent(""+orderEvent.getId(),"dLQ "+orderEvent.getPayload().toString().replaceAll("error", ""));
	        
	        }catch(Exception ex) {
	        	ex.printStackTrace();
	        }
	    }
		
		 
		@KafkaListener(topics = "dlq-topic-events", groupId = "order-event-consumer-group")
	    public void consumeDlq(String event, Acknowledgment acknowledgment) {
	       System.out.println("KafkaConsumer observer2 starts consumed event {} "+ event);
	        try {
	          //  dispatcher.getPublisher().notifyObserver(new Message(eventParser.parse(event)));
	            acknowledgment.acknowledge();
	        }  catch (Exception exception) {
	        	System.out.println("Exception occurs in KafkaConsumer brsObserver2 :: " +exception);
	        }
	        System.out.println("KafkaConsumer Observer2 ends");
		    }
}
