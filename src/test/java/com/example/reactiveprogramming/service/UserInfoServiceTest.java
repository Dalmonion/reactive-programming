package com.example.reactiveprogramming.service;

import com.github.tomakehurst.wiremock.WireMockServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.netty.http.client.HttpClient;
import reactor.test.StepVerifier;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.reactive.function.client.WebClient;

import java.time.Duration;

import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.serverError;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "spring.main.allow-bean-definition-overriding=true"
})
class UserInfoServiceTest {

    static WireMockServer orderSearchWireMock;
    static WireMockServer productInfoWireMock;

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add(
                "order-info.base-url",
                () -> orderSearchWireMock.baseUrl() + "/orderSearchService"
        );
        registry.add(
                "product-info.base-url",
                () -> productInfoWireMock.baseUrl() + "/productInfoService"
        );
    }

    @BeforeAll
    static void startWireMocks() {
        orderSearchWireMock = new WireMockServer(wireMockConfig().dynamicPort());
        productInfoWireMock = new WireMockServer(wireMockConfig().dynamicPort());

        orderSearchWireMock.start();
        productInfoWireMock.start();
    }

    @Autowired
    private UserInfoService service;

    @AfterAll
    static void stopWireMocks() {
        orderSearchWireMock.stop();
        productInfoWireMock.stop();
    }

    @BeforeEach
    void resetMocks() {
        orderSearchWireMock.resetAll();
        productInfoWireMock.resetAll();
    }

    @Test
    void testGetProductInfoOkResponse() {
        productInfoWireMock.stubFor(
                get(urlPathEqualTo("/productInfoService/product/names"))
                        .withQueryParam("productCode", equalTo("123214"))
                        .willReturn(okJson("""
                                                       {
                                                            "productId": "222",
                                                            "productCode": "123214",
                                                            "productName": "Milk",
                                                            "score": 9506.19
                                                        }
                                                   """))
        );

        var productInfoMono = service.getProductWithHighestScoreByProductCode("123214")
                .contextWrite(ctx -> ctx.put(
                        "requestId",
                        "test-request-id-1"
                ));
        ;

        StepVerifier.create(productInfoMono)
                .assertNext(product -> {
                    assertEquals("222", product.getProductId());
                    assertEquals("123214", product.getProductCode());
                    assertEquals("Milk", product.getProductName());
                    assertEquals(9506.19, product.getScore());
                })
                .verifyComplete();

        productInfoWireMock.verify(
                getRequestedFor(urlPathEqualTo("/productInfoService/product/names"))
                        .withQueryParam("productCode", equalTo("123214"))
        );
    }

    @Test
    void testGetProductInfoTimeoutResponse() {
        productInfoWireMock.stubFor(
                get(urlPathEqualTo("/productInfoService/product/names"))
                        .withQueryParam("productCode", equalTo("123214"))
                        .willReturn(okJson("""
                                                       {
                                                            "productId": "222",
                                                            "productCode": "123214",
                                                            "productName": "Milk",
                                                            "score": 9506.19
                                                        }
                                                   """)
                                            .withFixedDelay(6000)
                        )
        );

        var productInfoMono = service.getProductWithHighestScoreByProductCode("123214")
                .contextWrite(ctx -> ctx.put(
                        "requestId",
                        "test-request-id-2"
                ));
        ;

        StepVerifier.create(productInfoMono)
                .expectComplete()
                .verify();

        productInfoWireMock.verify(
                getRequestedFor(urlPathEqualTo("/productInfoService/product/names"))
                        .withQueryParam("productCode", equalTo("123214"))
        );
    }

    @Test
    void testGetOrdersByUserPhoneNumberOkResponse() {
        orderSearchWireMock.stubFor(
                get(urlPathEqualTo("/orderSearchService/order/phone"))
                        .withQueryParam("phoneNumber", equalTo("123456789"))
                        .willReturn(okJson("""
                                                       [
                                                             {
                                                                 "orderNumber": "Order_0",
                                                                 "productCode": "3852",
                                                                 "productInfoList": null
                                                             },
                                                             {
                                                                 "orderNumber": "Order_1",
                                                                 "productCode": "5256",
                                                                 "productInfoList": null
                                                             }
                                                         ]
                                                   """))
        );

        var ordersFlux = service.getOrdersByUserPhoneNumber("123456789")
                .contextWrite(ctx -> ctx.put(
                        "requestId",
                        "test-request-id-3"
                ));

        StepVerifier.create(ordersFlux.collectList())
                .assertNext(ordersList -> {
                    assertEquals(2, ordersList.size());

                    var order0 = ordersList.stream()
                            .filter(order -> "Order_0".equals(order.getOrderNumber()))
                            .findFirst().orElseThrow();

                    assertEquals("3852", order0.getProductCode());
                    assertNull(order0.getProductInfoList());

                    var order1 = ordersList.stream()
                            .filter(order -> "Order_1".equals(order.getOrderNumber()))
                            .findFirst().orElseThrow();

                    assertEquals("5256", order1.getProductCode());
                    assertNull(order1.getProductInfoList());
                })
                .verifyComplete();

        orderSearchWireMock.verify(
                getRequestedFor(urlPathEqualTo("/orderSearchService/order/phone"))
                        .withQueryParam("phoneNumber", equalTo("123456789"))
        );
    }

    @Test
    void testGetUserInfoByUserIdOkResponse() {
        orderSearchWireMock.stubFor(
                get(urlPathEqualTo("/orderSearchService/order/phone"))
                        .withQueryParam("phoneNumber", equalTo("123456789"))
                        .willReturn(okJson("""
                                                       [
                                                             {
                                                                 "orderNumber": "Order_0",
                                                                 "productCode": "3852",
                                                                 "productInfoList": null
                                                             },
                                                             {
                                                                 "orderNumber": "Order_1",
                                                                 "productCode": "5256",
                                                                 "productInfoList": null
                                                             }
                                                         ]
                                                   """))
        );

        productInfoWireMock.stubFor(
                get(urlPathEqualTo("/productInfoService/product/names"))
                        .withQueryParam("productCode", equalTo("3852"))
                        .willReturn(okJson("""
                                                       {
                                                            "productId": "222",
                                                            "productCode": "3852",
                                                            "productName": "Milk",
                                                            "score": 9506.19
                                                        }
                                                   """))
        );

        productInfoWireMock.stubFor(
                get(urlPathEqualTo("/productInfoService/product/names"))
                        .withQueryParam("productCode", equalTo("5256"))
                        .willReturn(okJson("""
                                                       {
                                                            "productId": "333",
                                                            "productCode": "5256",
                                                            "productName": "Meal",
                                                            "score": 100.01
                                                        }
                                                   """))
        );

        var userInfoFlux = service.getUserInfoByUserId("user1")
                .contextWrite(ctx -> ctx.put(
                        "requestId",
                        "test-request-id-4"
                ));

        StepVerifier.create(userInfoFlux.collectList())
                .assertNext(userInfos -> {
                    assertEquals(2, userInfos.size());

                    var userInfo1 = userInfos.stream()
                            .filter(ui -> "Order_0".equals(ui.getOrderNumber()))
                            .findFirst().orElseThrow();

                    assertEquals("John", userInfo1.getUserName());
                    assertEquals("123456789", userInfo1.getPhoneNumber());
                    assertEquals("Order_0", userInfo1.getOrderNumber());
                    assertEquals("3852", userInfo1.getProductCode());
                    assertEquals("Milk", userInfo1.getProductName());
                    assertEquals("222", userInfo1.getProductId());

                    var userInfo2 = userInfos.stream()
                            .filter(ui -> "Order_1".equals(ui.getOrderNumber()))
                            .findFirst().orElseThrow();

                    assertEquals("John", userInfo2.getUserName());
                    assertEquals("123456789", userInfo2.getPhoneNumber());
                    assertEquals("Order_1", userInfo2.getOrderNumber());
                    assertEquals("5256", userInfo2.getProductCode());
                    assertEquals("Meal", userInfo2.getProductName());
                    assertEquals("333", userInfo2.getProductId());
                })
                .verifyComplete();

        orderSearchWireMock.verify(
                getRequestedFor(urlPathEqualTo("/orderSearchService/order/phone"))
                        .withQueryParam("phoneNumber", equalTo("123456789"))
        );

        productInfoWireMock.verify(
                getRequestedFor(urlPathEqualTo("/productInfoService/product/names"))
                        .withQueryParam("productCode", equalTo("3852"))
        );

        productInfoWireMock.verify(
                getRequestedFor(urlPathEqualTo("/productInfoService/product/names"))
                        .withQueryParam("productCode", equalTo("5256"))
        );

        productInfoWireMock.verify(
                2,
                getRequestedFor(urlPathEqualTo("/productInfoService/product/names"))
        );
    }

    @Test
    void testGetUserInfoByUserIdProductServiceUnavailable() {
        orderSearchWireMock.stubFor(
                get(urlPathEqualTo("/orderSearchService/order/phone"))
                        .withQueryParam("phoneNumber", equalTo("123456789"))
                        .willReturn(okJson("""
                                                       [
                                                             {
                                                                 "orderNumber": "Order_0",
                                                                 "productCode": "3852",
                                                                 "productInfoList": null
                                                             },
                                                             {
                                                                 "orderNumber": "Order_1",
                                                                 "productCode": "5256",
                                                                 "productInfoList": null
                                                             }
                                                         ]
                                                   """))
        );

        productInfoWireMock.stubFor(
                get(urlPathEqualTo("/productInfoService/product/names"))
                        .willReturn(serverError())
        );

        var userInfoFlux = service.getUserInfoByUserId("user1")
                .contextWrite(ctx -> ctx.put(
                        "requestId",
                        "test-request-id-5"
                ));
        ;

        StepVerifier.create(userInfoFlux.collectList())
                .assertNext(userInfos -> {
                    assertEquals(2, userInfos.size());

                    var userInfo1 = userInfos.stream()
                            .filter(ui -> "Order_0".equals(ui.getOrderNumber()))
                            .findFirst().orElseThrow();

                    assertEquals("John", userInfo1.getUserName());
                    assertEquals("123456789", userInfo1.getPhoneNumber());
                    assertEquals("Order_0", userInfo1.getOrderNumber());
                    assertEquals("3852", userInfo1.getProductCode());
                    assertNull(userInfo1.getProductName());
                    assertNull(userInfo1.getProductId());

                    var userInfo2 = userInfos.stream()
                            .filter(ui -> "Order_1".equals(ui.getOrderNumber()))
                            .findFirst().orElseThrow();

                    assertEquals("John", userInfo2.getUserName());
                    assertEquals("123456789", userInfo2.getPhoneNumber());
                    assertEquals("Order_1", userInfo2.getOrderNumber());
                    assertEquals("5256", userInfo2.getProductCode());
                    assertNull(userInfo2.getProductName());
                    assertNull(userInfo2.getProductId());
                })
                .verifyComplete();

        orderSearchWireMock.verify(
                getRequestedFor(urlPathEqualTo("/orderSearchService/order/phone"))
                        .withQueryParam("phoneNumber", equalTo("123456789"))
        );

        productInfoWireMock.verify(
                2,
                getRequestedFor(urlPathEqualTo("/productInfoService/product/names"))
        );
    }

    @Test
    void testGetUserInfoByUserIdUserNotFound() {
        var userInfoFlux = service.getUserInfoByUserId("user999")
                .contextWrite(ctx -> ctx.put(
                        "requestId",
                        "test-request-id-6"
                ));
        ;

        StepVerifier.create(userInfoFlux)
                .expectComplete()
                .verify();

        productInfoWireMock.verify(
                0,
                getRequestedFor(urlPathEqualTo("/orderSearchService/order/phone"))
        );

        productInfoWireMock.verify(
                0,
                getRequestedFor(urlPathEqualTo("/productInfoService/product/names"))
        );
    }

    @TestConfiguration
    static class TestConfig {
        @Bean(name = "orderSearchClient")
        WebClient orderSearchClient(@Value("${order-info.base-url}") String baseUrl) {
            return WebClient.builder()
                    .baseUrl(baseUrl)
                    .build();
        }

        @Bean(name = "productInfoClient")
        WebClient productInfoClient(@Value("${product-info.base-url}") String baseUrl) {
            return WebClient.builder()
                    .baseUrl(baseUrl)
                    .clientConnector(
                            new ReactorClientHttpConnector(
                                    HttpClient.create()
                                            .responseTimeout(Duration.ofMillis(100))
                            )
                    )
                    .build();
        }
    }
}