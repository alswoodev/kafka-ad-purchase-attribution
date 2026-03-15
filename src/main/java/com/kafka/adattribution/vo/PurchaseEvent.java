package com.kafka.adattribution.vo;

import lombok.Data;

@Data
public class PurchaseEvent {
    // SAMPLE DATA
    // { "orderId": "5", "userId": "5",  "product": {"id": "5", "price":"12000"},  "purchasedAt": "20260203150000"}

    String orderId;
    String userId;
    Product product;
    String purchasedAt;
}
