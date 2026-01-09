package com.example.reactiveprogramming.config;

import jakarta.annotation.PostConstruct;
import org.reactivestreams.Subscription;
import org.slf4j.MDC;
import reactor.core.CoreSubscriber;
import reactor.core.publisher.Hooks;
import reactor.core.publisher.Operators;
import reactor.util.context.Context;

import org.springframework.context.annotation.Configuration;

@Configuration
public class ReactorMdcConfiguration {

    @PostConstruct
    public void setupMdc() {
        Hooks.onEachOperator(
                "mdc",
                Operators.lift((scannable, subscriber) ->
                                       new CoreSubscriber<>() {

                                           @Override
                                           public void onSubscribe(Subscription s) {
                                               subscriber.onSubscribe(s);
                                           }

                                           @Override
                                           public void onNext(Object o) {
                                               copyToMdc(subscriber.currentContext());
                                               subscriber.onNext(o);
                                           }

                                           @Override
                                           public void onError(Throwable t) {
                                               copyToMdc(subscriber.currentContext());
                                               subscriber.onError(t);
                                           }

                                           @Override
                                           public void onComplete() {
                                               copyToMdc(subscriber.currentContext());
                                               subscriber.onComplete();
                                           }

                                           @Override
                                           public Context currentContext() {
                                               return subscriber.currentContext();
                                           }

                                           private void copyToMdc(Context context) {
                                               if (context.hasKey("requestId")) {
                                                   MDC.put("requestId", context.get("requestId").toString());
                                               } else {
                                                   MDC.remove("requestId");
                                               }
                                           }
                                       })
        );
    }
}
