package com.example.reactiveprogramming.service;

import com.example.reactiveprogramming.domain.Order;
import com.example.reactiveprogramming.domain.ProductInfo;
import com.example.reactiveprogramming.domain.User;
import com.example.reactiveprogramming.domain.UserInfo;
import io.netty.handler.timeout.ReadTimeoutException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.util.UriComponentsBuilder;

import java.time.Duration;
import java.util.Comparator;
import java.util.concurrent.TimeoutException;

@Slf4j
@Service
@RequiredArgsConstructor
public class UserInfoService {
    private final WebClient orderSearchClient;
    private final WebClient productInfoClient;
    private final UserService userService;

    public Flux<UserInfo> getUserInfoByUserId(String userId) {
        var userMono = userService.getUserById(userId)
                .onErrorResume(ex -> {
                    log.warn("User with id = {} was not found.", userId);
                    return Mono.empty();
                })
                .contextWrite(ctx -> ctx.put("requestId", "1234-5678"))
                .log();

        return userMono
                .flatMapMany(user -> getOrdersByUserPhoneNumber(user.getPhone())
                        .flatMap(
                                order -> getProductWithHighestScoreByProductCode(order.getProductCode())
                                        .map(productInfo -> toUserInfo(
                                                user,
                                                order,
                                                productInfo
                                        ))
                                        .defaultIfEmpty(toUserInfo(
                                                user,
                                                order,
                                                null
                                        ))
                                        .subscribeOn(Schedulers.boundedElastic())
                                , 5
                        )
                );
    }

    public Flux<Order> getOrdersByUserPhoneNumber(String phoneNumber) {
        var uri = UriComponentsBuilder.fromUriString("/order/phone")
                .queryParam("phoneNumber", phoneNumber)
                .buildAndExpand()
                .toUriString();

        return orderSearchClient.get().uri(uri)
                .retrieve()
                .bodyToFlux(Order.class)
                .log();
    }

    public Mono<ProductInfo> getProductWithHighestScoreByProductCode(String productCode) {
        var uri = UriComponentsBuilder.fromUriString("/product/names")
                .queryParam("productCode", productCode)
                .buildAndExpand()
                .toUriString();

        return productInfoClient.get()
                .uri(uri)
                .retrieve()
                .bodyToFlux(ProductInfo.class)
                .timeout(Duration.ofSeconds(5))
                .onErrorResume(error -> {
                                   if (error.getCause() instanceof ReadTimeoutException
                                           || error.getCause() instanceof TimeoutException) {
                                       log.warn("Timeout error occurred while trying to get products");
                                   } else {
                                       log.warn(
                                               "Error occurred while trying to get products. Error message: {}.",
                                               error.getMessage()
                                       );
                                   }
                                   return Mono.empty();
                               }
                )
                .sort(Comparator.comparing(
                        ProductInfo::getScore,
                        Comparator.nullsLast(Comparator.naturalOrder())
                ).reversed())
                .next()
                .log();
    }

    public Flux<ProductInfo> getProductsByProductCode(String productCode) {
        var uri = UriComponentsBuilder.fromUriString("/product/names")
                .queryParam("productCode", productCode)
                .buildAndExpand()
                .toUriString();

        return productInfoClient.get().uri(uri)
                .retrieve()
                .bodyToFlux(ProductInfo.class)
                .log();
    }

    private UserInfo toUserInfo(User user, Order order, ProductInfo product) {
        return UserInfo.builder()
                .orderNumber(order.getOrderNumber())
                .userName(user.getName())
                .phoneNumber(user.getPhone())
                .productCode(order.getProductCode())
                .productId(product != null ? product.getProductId() : null)
                .productName(product != null ? product.getProductName() : null)
                .build();
    }
}
