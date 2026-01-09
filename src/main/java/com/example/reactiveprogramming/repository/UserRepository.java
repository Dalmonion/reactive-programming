package com.example.reactiveprogramming.repository;

import com.example.reactiveprogramming.domain.User;
import reactor.core.publisher.Mono;

import org.springframework.data.mongodb.repository.ReactiveMongoRepository;

public interface UserRepository extends ReactiveMongoRepository<User, String> {
    Mono<User> findUserById(String id);
}
