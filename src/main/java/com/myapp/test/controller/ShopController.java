package com.myapp.test.controller;

import java.util.List;

import javax.websocket.server.PathParam;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.example.avro.OrderEvent;
import com.myapp.test.model.OrderEventRequest;
import com.myapp.test.model.Shop;
import com.myapp.test.service.KafkaConsumer;
import com.myapp.test.service.KafkaProducerService;
import com.myapp.test.service.ShopService;

import io.swagger.v3.oas.annotations.parameters.RequestBody;

@RestController
@RequestMapping("/shop")
public class ShopController {

	@Autowired
	ShopService service;
	
	@Autowired
	KafkaProducerService producer;
	
	@Autowired
	KafkaConsumer consumer;

	@GetMapping
	public ResponseEntity<List<Shop>> getAllShops() {
		return ResponseEntity.ok(service.getAll());
	}
	
	@GetMapping("/{id}")
	public ResponseEntity<List<Shop>> getSomeShops(@PathParam("id") String id) {
		try {
		return ResponseEntity.ok(service.getSome());
		} catch(Exception e) {
			e.printStackTrace();
		}
		return null;
	}
	
	@PostMapping
	public ResponseEntity<String> postMsgToKafka(@RequestParam  String id, @RequestParam String msg){
		
		producer.sendOrderEvent(id,msg);
		return ResponseEntity.ok("message produced!!!!");
		
	}
		

}
