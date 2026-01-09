package com.example.reactiveprogramming.config;

import reactor.core.publisher.Mono;

import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;

import java.util.UUID;

@Component
public class RequestWebFilter implements WebFilter {
    private static final String REQUEST_ID_HEADER = "requestId";

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        var requestId = exchange.getRequest()
                .getHeaders()
                .getFirst(REQUEST_ID_HEADER);

        if (requestId == null || requestId.isBlank()) {
            requestId = UUID.randomUUID().toString();
        }

        var finalRequestId = requestId;

        return chain.filter(exchange)
                .contextWrite(context -> context.put("requestId", finalRequestId));
    }
}
