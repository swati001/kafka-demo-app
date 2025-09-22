package com.myapp.test.service;

import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.reactive.function.client.WebClient;

import com.myapp.test.model.AuditRecord;
import com.myapp.test.model.User;
import com.myapp.test.utility.AppException;
import com.myapp.test.utility.UserNotFoundException;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Service
public class UserService {

	private static final Logger LOGGER = LoggerFactory.getLogger(UserService.class);
	
    private final String JSON_API_URL = "https://jsonplaceholder.typicode.com";
    
    private RestTemplate restTemplate;
    private WebClient webClient;
    
    UserService() {
    	this(WebClient.builder(), new RestTemplate());
    	
    }

    public UserService(WebClient.Builder builder, RestTemplate restTemplate) {
        this.webClient = builder.baseUrl(JSON_API_URL).build();
        this.restTemplate = restTemplate;
       
    }
   
    public Flux<User> getAllUsers() {
    	
    Flux<User> flux=webClient.get().uri("/users").retrieve().bodyToFlux(User.class);
      //  ResponseEntity<User[]> response = restTemplate.getForEntity(JSON_API_URL, User[].class);
        
    	
        return flux;
    }

    public Mono<User> getUserById(Long id) {
    	try {
    		
    		LOGGER.info("****getUserById()***");
    		//Flux<User> flux=webClient.get().uri("/users/"+id).retrieve().bodyToFlux(User.class);
    		
           // ResponseEntity<User> response = restTemplate.getForEntity(JSON_API_URL + "/" + id, User.class);
            
    		Mono<User> flux=webClient.get()
    		        .uri("/users/"+id)
    		        .retrieve()
    		        .onStatus(
    		            status -> status.is4xxClientError(),
    		            clientResponse -> clientResponse.bodyToMono(AppException.class)
    		            .map(errorBody -> new Exception("Client error: " + errorBody))
    		        )
    		        .bodyToMono(User.class)
    		        .onErrorResume(e -> {
    		            // Log or transform the exception
    		            System.err.println("Error fetching users: " + e.getMessage());
    		            return Mono.empty(); // or Flux.error(e) if you want to propagate it
    		        });
    		    	
    		
    		
//    		if (response.getStatusCode().is2xxSuccessful() && response.getBody() != null) {
//                return response.getBody();
//            } else {
//                throw new UserNotFoundException(id);
//            }
    		return flux;
        }  
    	catch (HttpClientErrorException.NotFound  e) {
            throw new UserNotFoundException(id);
        }
    	catch (RestClientException ex) {
    		LOGGER.info("****AppExeception***");
            throw new AppException("Error occurred in retrieving user by id" + id, ex);
        }
		
    	
    }

    public User createNewUser(User user) {
    	try {
    		HttpHeaders headers = new HttpHeaders();
            headers.setContentType(MediaType.APPLICATION_JSON);
            HttpEntity<User> request = new HttpEntity<>(user, headers);
            
            ResponseEntity<User> response =  restTemplate.postForEntity(JSON_API_URL, request, User.class);
            
            return response.getBody();
    	} catch(RestClientException ex) {
            throw new AppException("Error occurred in creating new user", ex);
        }
    }

    public User updateUser(Long id, User user) {
       try {
    	   HttpHeaders headers = new HttpHeaders();
           headers.setContentType(MediaType.APPLICATION_JSON);
           HttpEntity<User> request = new HttpEntity<>(user, headers);
       
        ResponseEntity<User> response = restTemplate.exchange(JSON_API_URL + "/" + id, HttpMethod.PUT, request, User.class);
        return response.getBody();
       }
       catch (HttpClientErrorException.NotFound  e) {
           throw new UserNotFoundException(id);
       }
       catch(RestClientException ex) {
           throw new AppException("Error occurred in updating user by id" + id, ex);
       }
    }

    public void deleteUser(Long id) {
        try {
        	restTemplate.delete(JSON_API_URL + "/" + id);
        }catch (HttpClientErrorException.NotFound  e) {
            throw new UserNotFoundException(id);
        }
        catch(RestClientException ex) {
            throw new AppException("Error occurred in deleting user by id" + id, ex);
        }
    }
    
    
    public Flux<User> searchUsers(Long id) {
        try {
        	LOGGER.info("****searchUser***");
        	String search_url = JSON_API_URL;
        	
        	// webClient =  WebClient.builder().baseUrl(search_url).build();
        			 
            if (id != null) {
            	search_url += "?id=" + id;
            }
            LOGGER.info("........."+search_url);
            
            Flux<User> response = webClient.get()
            	       .uri(uriBuilder -> uriBuilder
            	           .path("https://jsonplaceholder.typicode.com/users")
            	           .queryParam("id", id)
            	           .build())
            	       .retrieve()
            	       .bodyToFlux(User.class);
           // ResponseEntity<User[]> response = restTemplate.getForEntity(search_url, User[].class);
          //  List<User> users = Arrays.asList(response.getBody());
            return response;

        } catch (RestClientException ex) {
        	LOGGER.info("****AppExeception***");
            throw new AppException("Error occurred while searching users", ex);
        }catch(Exception e) {
        	LOGGER.info("****Exeception***");
        	 throw new AppException("Error occurred while searching users", e);
        }
		
    }
    
    @Async
    public CompletableFuture<Boolean> sendEmail(String recipient, String body) {
        // logic to send email
        if (recipient == null) throw new IllegalArgumentException("Recipient required");
        simulateDelay();
        return CompletableFuture.completedFuture(true);
    }

    private void simulateDelay() {
        try { Thread.sleep(500); } catch (InterruptedException e) {}
    }
    
    @Autowired
    private PaymentGatewayClient client;

    public String makePayment(double amount) {
        int attempts = 0;
        while (attempts < 3) {
            try {
                return client.callExternalAPI(amount);
            } catch (RuntimeException e) {
                attempts++;
            }
        }
        throw new IllegalStateException("All attempts failed");
    }
    
    
    public double applyDiscount(double price, String customerType) {
        if ("PREMIUM".equals(customerType)) {
           System.out.println("Applying premium discount");
            return price * 0.9;
        } else if ("NEW".equals(customerType)) {
        	System.out.println("Applying new customer discount");
            return price * 0.95;
        }
        return price;
    }
    
    
    public AuditRecord generateAudit(String action) {
        AuditRecord record = new AuditRecord();
        record.setId(UUID.randomUUID().toString());
        record.setAction(action);
        record.setTimestamp(LocalDateTime.now());
        return record;
    }
}
