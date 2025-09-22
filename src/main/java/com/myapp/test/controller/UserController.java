package com.myapp.test.controller;


import java.util.List;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.myapp.test.model.User;
import com.myapp.test.service.UserService;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("/user")
public class UserController {

	@Autowired
    private UserService userService;

    @GetMapping("/all")
    public ResponseEntity<Flux<User>> getUsers() {
        return ResponseEntity.ok(userService.getAllUsers());
    }

    @GetMapping("/{id}")
    public ResponseEntity<Mono<User>> getUserById(@PathVariable Long id) {
    	
        return ResponseEntity.ok(userService.getUserById(id));
    }
    

    @PostMapping
    public ResponseEntity<User> createUser(@RequestBody User user) {
    	
        return ResponseEntity.ok(userService.createNewUser(user));
    }

   @PutMapping("/{id}")
   public ResponseEntity<User> updateUser(@PathVariable Long id, @RequestBody User user) {
   	
       return ResponseEntity.ok(userService.updateUser(id, user));
   }
    @DeleteMapping("/{id}")
    public ResponseEntity<Void> deleteUser(@PathVariable Long id) {
        userService.deleteUser(id);
        return ResponseEntity.noContent().build();
    }
    
    @GetMapping("/search")
    public ResponseEntity<Flux<User>> searchUsers(@RequestParam(required = true) Long id) {
    	System.out.println("*****");
        return ResponseEntity.ok(userService.searchUsers(id));
    }

}
