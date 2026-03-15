package com.kafka.adattribution.vo;

import lombok.Data;

@Data
public class AdAttributionEvent {
    String adId; 
    String userId;
    Product product;
    String orderId;
}