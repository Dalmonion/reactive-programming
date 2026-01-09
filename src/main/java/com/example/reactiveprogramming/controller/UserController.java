package com.example.reactiveprogramming.controller;

import com.example.reactiveprogramming.domain.User;
import com.example.reactiveprogramming.service.UserService;
import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequiredArgsConstructor
@RequestMapping("/users")
public class UserController {

    private final UserService userService;

    @GetMapping("/{userId}")
    public Mono<User> getUser(@PathVariable String userId) {
        return userService.getUserById(userId);
    }

    @GetMapping("/phonenumber/{userId}")
    public Mono<String> getUserPhone(@PathVariable String userId) {
        return userService.getUserPhoneNumberByUserId(userId);
    }

    @GetMapping()
    public Flux<User> getUser() {
        return userService.getAllUsers();
    }
}
