package com.myapp.test;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.retry.annotation.EnableRetry;

@SpringBootApplication(scanBasePackages = {"com.myapp.test.*"})
@EnableRetry
@EnableKafkaStreams
public class TestApplication {

	public static void main(String[] args) {
		System.out.println("here ******************************");
		SpringApplication.run(TestApplication.class, args);
	}

}
