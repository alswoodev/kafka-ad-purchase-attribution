package com.kafka.adattribution.vo;

import lombok.Data;

@Data
public class AdEvent {
    // SAMPLE DATA
    // {"userId": "5", "productId": "5", "adId": "5", "adType": "banner", "watchingTime": "30", "watchedAt": "20260315070000"}

    String userId;
    String productId; 
    String adId;
    String adType; // banner, clip, main, live
    String watchingTime;
    String watchedAt;
}