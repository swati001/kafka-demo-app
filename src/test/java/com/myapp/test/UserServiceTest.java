package com.myapp.test;

import static org.junit.Assert.assertTrue;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import java.util.function.Predicate;

import org.junit.Ignore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClient.RequestHeadersUriSpec;

import com.myapp.test.model.Address;
import com.myapp.test.model.Company;
import com.myapp.test.model.User;
import com.myapp.test.service.PaymentGatewayClient;
import com.myapp.test.service.UserService;
import com.myapp.test.utility.AppException;
import com.myapp.test.utility.UserNotFoundException;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
//import reactor.test.StepVerifier;

@ExtendWith(MockitoExtension.class)
public class UserServiceTest {

	@Mock
	private WebClient mockWebClient;
	@Mock
	private WebClient.ResponseSpec  responseSpec;
	
	@Mock 
	private WebClient.RequestHeadersUriSpec<?> uriSpec;
	
	@Mock 
	private WebClient.RequestHeadersSpec<?> headerSpec;
	
	@Mock
    private WebClient.Builder builder;
	
	@Mock
	private RestTemplate restTemplate;
	
	@Mock
	PaymentGatewayClient client;
	
	private UserService userService;
	
	private User user1, user2;
	
	@BeforeEach
    void setup() {
        // mock builder.build() to return the mocked webClient
        when(builder.baseUrl(anyString())).thenReturn(builder);
        when(builder.build()).thenReturn(mockWebClient);

        // Inject the builder manually
        userService = new UserService(builder, restTemplate);
        ReflectionTestUtils.setField(userService, "client", client);
        
        //userService = new UserService(restTemplate);
        
         user1 =new User();
		Company c1 = new Company();
		Address add1 = new Address();
		add1.setCity("navada");add1.setZipcode("25415");add1.setStreet("north street");
		c1.setBs("bs1");c1.setName("company1");c1.setCatchPhrase("abcdjfhdsj");
		
		user1.setId(1L); user1.setName("user1"); user1.setEmail("abcd.user1.com");
		user1.setCompany(c1); user1.setAddress(add1);
		
		user2 =new User();
		Company c2 = new Company();
		Address add2 = new Address();
		add2.setCity("LosAngeles");add2.setZipcode("32671");add2.setStreet("south street");
		c2.setBs("bs2");c2.setName("company2");c2.setCatchPhrase("erutyiurt");
		
		user2.setId(2L); user2.setName("user2"); user2.setEmail("defg.user2.com");
		user2.setCompany(c2); user2.setAddress(add2);
    }
	
	@Test
    void getAllUsers_returnsExpectedFlux() {
		
		 Flux<User> mockFlux = Flux.just(user1, user2);
		 
		
		 when(mockWebClient.get())
	        .thenReturn((RequestHeadersUriSpec) uriSpec);   // <─ fix
		
		 Mockito.<WebClient.RequestHeadersSpec<?>>when(uriSpec.uri("/users")).thenReturn(headerSpec);
	    when(headerSpec.retrieve()).thenReturn(responseSpec);
		 
	    when(responseSpec.bodyToFlux(User.class)).thenReturn(mockFlux);
	    
	    Flux<User> result = userService.getAllUsers();
	    
	    StepVerifier.create(result).expectNext(user1, user2).verifyComplete();
	    
	    verify(mockWebClient).get();
        verify(uriSpec).uri("/users");
        verify(headerSpec).retrieve();
        verify(responseSpec).bodyToFlux(User.class);
	}
	
	@Test
	void getUserById_onSuccess() {
		Mono<User> mono= Mono.just(user1);
		long id=1L;
		
		when(mockWebClient.get()).thenReturn((RequestHeadersUriSpec) uriSpec);   // <─ fix
		Mockito.<WebClient.RequestHeadersSpec<?>>when(uriSpec.uri("/users/"+id)).thenReturn(headerSpec);
	    when(headerSpec.retrieve()).thenReturn(responseSpec);
	    when(responseSpec.onStatus(any(), any())).thenReturn(responseSpec);
	    when(responseSpec.bodyToMono(User.class)).thenReturn(mono);
	    
	    Mono<User> result = userService.getUserById(1L);
	    
	    StepVerifier.create(result).expectNext(user1).verifyComplete();
	    verify(mockWebClient).get();
        verify(uriSpec).uri("/users/1");
        verify(headerSpec).retrieve();
        verify(responseSpec).bodyToMono(User.class);
	}
	
	//@Test
	@Ignore
	void getUserById_onError() {
		AppException appException = new AppException("User not found", new UserNotFoundException(1L));
        ClientResponse mockClientResponse = Mockito.mock(ClientResponse.class);
        
        when(mockWebClient.get()).thenReturn((RequestHeadersUriSpec) uriSpec);   // <─ fix
		Mockito.<WebClient.RequestHeadersSpec<?>>when(uriSpec.uri("/users/999")).thenReturn(headerSpec);
	    when(headerSpec.retrieve()).thenReturn(responseSpec);
	    
	    when(responseSpec.onStatus(any(), any())).thenAnswer(invocation -> 
	    {
	    Predicate<HttpStatus> predicate = invocation.getArgument(0);
        Function<ClientResponse, Mono<? extends Throwable>> errorMapper = invocation.getArgument(1);

        // Simulate predicate evaluating to true
        if (predicate.test(HttpStatus.NOT_FOUND)) {
            
            // Simulate bodyToMono(AppException.class) returning a Mono with AppException
           // when(mockClientResponse.bodyToMono(AppException.class)).thenReturn(Mono.just(appException));

            // Return modified responseSpec that will throw AppException
            return Mono.error( appException);
        }
        return responseSpec;
    });
	    
	   // when(mockClientResponse.bodyToMono(AppException.class)).thenReturn(Mono.just(appException));
	    
	   // when(responseSpec.bodyToMono(User.class)).thenReturn(Mono.error(appException));
	    
	    StepVerifier.create(userService.getUserById(999L)).expectErrorMatches(ex ->
        ex instanceof AppException &&
        ex.getMessage().contains("Client error: " + "User not found")
)
        .verify();
	}
	
	@Test
	void createNewUser() {
		User inputUser = user1;
        User createdUser = user1;

        ResponseEntity<User> responseEntity =
            new ResponseEntity<>(createdUser, HttpStatus.CREATED);
        
        when(restTemplate.postForEntity(
                anyString(),
                any(HttpEntity.class),
                eq(User.class)
        )).thenReturn(responseEntity);

        User result = userService.createNewUser(inputUser);
        assertEquals("user1", result.getName());
        assertEquals(inputUser.getCompany(), result.getCompany());
	}
	
	@Test
	void updateUser() {
		User inputUser = user1;
        User updatedUser = user2;

        ResponseEntity<User> responseEntity =
            new ResponseEntity<>(updatedUser, HttpStatus.OK);
        
        when(restTemplate.exchange(
                anyString(),
                eq(HttpMethod.PUT),
                any(HttpEntity.class),
                eq(User.class)
        )).thenReturn(responseEntity);

        User result = userService.updateUser(1L,inputUser);
        assertEquals("user2", result.getName());
        assertEquals(updatedUser.getCompany(), result.getCompany());
	}
	
	@Test
	void updateUser_shouldThrowAppException_on404NotFound() {
	    User user = user1;

	    when(restTemplate.exchange(
	            anyString(),
	            eq(HttpMethod.PUT),
	            any(HttpEntity.class),
	            eq(User.class)
	    )).thenThrow(new HttpClientErrorException(HttpStatus.NOT_FOUND, "User not found"));

	    AppException ex = assertThrows(AppException.class, () ->
	            userService.updateUser(1L,user));

	    assertTrue(ex.getMessage().contains("Error occurred in updating user by id"));
	    assertTrue(ex.getCause() instanceof HttpClientErrorException);
	    assertEquals(HttpStatus.NOT_FOUND, ((HttpClientErrorException) ex.getCause()).getStatusCode());
	}
	
	@Test
	void deleteUser() {
		long id=1L;
		doNothing().when(restTemplate).delete(anyString());
		userService.deleteUser(id);
		verify(restTemplate).delete("https://jsonplaceholder.typicode.com/1");
	}
	
	@Test
	void deleteUser_shouldThrowException() {
		long id=999L;
		doThrow(new HttpClientErrorException(HttpStatus.NOT_FOUND, "User not found")).when(restTemplate).delete(anyString());
		AppException ex = assertThrows(AppException.class, () ->
        userService.deleteUser(id));
		
		assertTrue(ex.getMessage().contains("Error occurred in deleting user by id"+id));
	}
	
	
	@Test
	void sendEmail() throws InterruptedException, ExecutionException {
		 CompletableFuture<Boolean> resultFuture = userService.sendEmail("user@example.com", "Hello");

	        Boolean result = resultFuture.get(); // Wait for async result

	        assertTrue(result);
	}
	
	@Test
    void sendEmail_shouldThrowException_whenRecipientIsNull() {
        assertThrows(IllegalArgumentException.class, () ->
                userService.sendEmail(null, "body").join()
        );
    }
	
	@Test
	void makePayment() {
		int i=0;
		when(client.callExternalAPI(10.0)).thenReturn("a");
		String a = userService.makePayment(10.0);
	    assertEquals("a", a)      ;
	    verify(client, times(1)).callExternalAPI(10.0);
	    
	}
	
	@Test
	void applyDiscount() {
	       String custType="PREMIUM" ;
	       double price = 10.0;
	       double returnamt = userService.applyDiscount(price, custType);
	       assertEquals(9.0, returnamt, 0.0001);
	        
	        custType="NEW" ;
	        returnamt = userService.applyDiscount(price, custType);
	        
	        assertEquals(9.5, returnamt, 0.0001);
	}
}
