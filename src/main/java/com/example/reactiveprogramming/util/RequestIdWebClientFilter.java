package com.example.reactiveprogramming.util;

import lombok.experimental.UtilityClass;
import reactor.core.publisher.Mono;

import org.springframework.web.reactive.function.client.ClientRequest;
import org.springframework.web.reactive.function.client.ExchangeFilterFunction;

@UtilityClass
public final class RequestIdWebClientFilter {

    public static ExchangeFilterFunction propagateRequestId() {
        return (request, next) ->
                Mono.deferContextual(ctx -> {
                    ClientRequest.Builder builder = ClientRequest.from(request);

                    if (ctx.hasKey("requestId")) {
                        builder.header("requestId", ctx.get("requestId").toString());
                    }

                    return next.exchange(builder.build());
                });
    }
}
