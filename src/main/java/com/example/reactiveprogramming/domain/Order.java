package com.example.reactiveprogramming.domain;

import lombok.AllArgsConstructor;
import lombok.Data;

import java.util.List;

@Data
@AllArgsConstructor
public class Order {
    private String orderNumber;
    private String productCode;
    private List<ProductInfo> productInfoList;
}
