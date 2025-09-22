package com.myapp.test.service;

import java.util.ArrayList;

import org.springframework.retry.annotation.Backoff;
import org.springframework.retry.annotation.Recover;
import org.springframework.retry.annotation.Retryable;
import org.springframework.stereotype.Service;
import com.myapp.test.model.Shop;
import com.myapp.test.utility.NoShopFoundException;

import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;

@Service
public class ShopService {

	 private int attemptCount = 0;
	 
	java.util.List<Shop> list = new ArrayList<>();
	
	@Retryable(value= {NoShopFoundException.class}, maxAttempts = 2, backoff = @Backoff(delay = 1000L, multiplier = 2.0, maxDelay = 30000L))
	public java.util.List<Shop> getAll() {
		attemptCount++;
		System.out.println("Attempting operation... (Attempt " + attemptCount + ")");
		if(attemptCount < 3) {
		throw new NoShopFoundException("no shop found!!!!");
		} else  {
			list.add(new Shop(1L,"bookshop", "books", "abc"));
			attemptCount=0;
			return list;
		}
	}
	
	@CircuitBreaker(name="shop-service", fallbackMethod = "recover")
	public java.util.List<Shop> getSome() {
		
		System.out.println("Attempting operation... + ");
		
		throw new NoShopFoundException("no shop found!!!!");
		
	}
	
	//@Recover
    public java.util.List<Shop> recover(NoShopFoundException e) {
        System.err.println("All retry attempts failed. Recovering from: " + e.getMessage());
        // Perform fallback actions, log the error, etc.
        return new ArrayList<>();
    }
}
