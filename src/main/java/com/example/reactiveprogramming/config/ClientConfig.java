package com.example.reactiveprogramming.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.reactive.function.client.WebClient;

@Configuration
public class ClientConfig {

    @Bean(name = "orderSearchClient")
    public WebClient orderSearchClient() {
        return WebClient.builder()
                .baseUrl("http://localhost:8081/orderSearchService")
                .build();
    }

    @Bean(name = "productInfoClient")
    public WebClient productInfoClient() {
        return WebClient.builder()
                .baseUrl("http://localhost:8082/productInfoService")
                .build();
    }
}
