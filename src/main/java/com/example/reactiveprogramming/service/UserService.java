package com.example.reactiveprogramming.service;

import com.example.reactiveprogramming.domain.User;
import com.example.reactiveprogramming.exception.UserNotFoundException;
import com.example.reactiveprogramming.repository.UserRepository;
import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class UserService {

    private final UserRepository userRepository;

    public Mono<User> getUserById(String userId) {
        return userRepository.findUserById(userId)
                .switchIfEmpty(Mono.error(new UserNotFoundException(userId)));
    }

    public Flux<User> getAllUsers() {
        return userRepository.findAll();
    }

    public Mono<String> getUserPhoneNumberByUserId(String userId) {
        return getUserById(userId)
                .map(User::getPhone);
    }
}
