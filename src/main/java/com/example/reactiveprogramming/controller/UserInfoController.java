package com.example.reactiveprogramming.controller;

import com.example.reactiveprogramming.domain.Order;
import com.example.reactiveprogramming.domain.ProductInfo;
import com.example.reactiveprogramming.domain.UserInfo;
import com.example.reactiveprogramming.service.UserInfoService;
import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequiredArgsConstructor
@RequestMapping("/user-info")
public class UserInfoController {

    private final UserInfoService userInfoService;

    @GetMapping("/orders/{phoneNumber}")
    public Flux<Order> getUserOrders(@PathVariable String phoneNumber) {
        return userInfoService.getOrdersByUserPhoneNumber(phoneNumber);
    }

    @GetMapping("/products/{productCode}")
    public Flux<ProductInfo> getProductsByProductCode(@PathVariable String productCode) {
        return userInfoService.getProductsByProductCode(productCode);
    }

    @GetMapping("/products/highest-score/{productCode}")
    public Mono<ProductInfo> getProductWithHighestScoreByProductCode(@PathVariable String productCode) {
        return userInfoService.getProductWithHighestScoreByProductCode(productCode);
    }

    @GetMapping("/products/user/{userId}")
    public Flux<UserInfo> getUserInfoByUserId(@PathVariable String userId) {
        return userInfoService.getUserInfoByUserId(userId);
    }
}
