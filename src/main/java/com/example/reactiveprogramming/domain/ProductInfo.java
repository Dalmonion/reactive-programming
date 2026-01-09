package com.example.reactiveprogramming.domain;

import lombok.AllArgsConstructor;
import lombok.Data;

@Data
@AllArgsConstructor
public class ProductInfo {
    private String productId;
    private String productCode;
    private String productName;
    private double score;
}
