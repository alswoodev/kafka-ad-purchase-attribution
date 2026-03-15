package com.kafka.adattribution.service;

import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.ValueJoiner;
import org.apache.kafka.streams.state.KeyValueStore;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Service;

import com.kafka.adattribution.vo.AdAttributionEvent;
import com.kafka.adattribution.vo.AdEvent;
import com.kafka.adattribution.vo.PurchaseEvent;

@Service
public class AdAttributionService {
    @Autowired
    public void buildPipeline(StreamsBuilder sb) {
        // Generate SerDes for each VO to handle serialization/deserialization
        Serde<AdAttributionEvent> adAttributionEventSerde = new JsonSerde<>(AdAttributionEvent.class);
        Serde<AdEvent> adEventSerde = new JsonSerde<>(AdEvent.class);
        Serde<PurchaseEvent> purchaseEventSerde = new JsonSerde<>(PurchaseEvent.class);

        // Consume the ad topic
        KTable<String, AdEvent> adTable = sb.stream("ad", Consumed.with(Serdes.String(), adEventSerde))
                .selectKey((k,v) -> v.getUserId() + "_" + v.getProductId()) // key : userID_productID
                .filter((k,v)-> Integer.parseInt(v.getWatchingTime()) > 10) // Consume ad events only if user watched the ad for more than 10 seconds
                .toTable(Materialized.<String, AdEvent, KeyValueStore<Bytes, byte[]>>as("adStore")
                        .withKeySerde(Serdes.String())
                        .withValueSerde(adEventSerde)
                        );

        // Consume the purchase topic
        KTable<String, PurchaseEvent> purchaseTable = sb.stream("purchase", Consumed.with(Serdes.String(), purchaseEventSerde))
                .selectKey((k,v)-> v.getUserId()+"_"+v.getProduct().getId())
                .filter((k,v) -> v.getProduct().getPrice() < 1000000)
                .toTable(Materialized.<String, PurchaseEvent, KeyValueStore<Bytes, byte[]>>as("purchaseStore")
                        .withKeySerde(Serdes.String())
                        .withValueSerde(purchaseEventSerde)
                    );

        // Define value joiner
        ValueJoiner<AdEvent, PurchaseEvent, AdAttributionEvent> tableStreamJoiner = (left, right) -> {
            AdAttributionEvent returnValue = new AdAttributionEvent();
            returnValue.setAdId(left.getAdId());
            returnValue.setUserId(right.getUserId());
            returnValue.setOrderId(right.getOrderId());
            returnValue.setProduct(right.getProduct());
            return returnValue;
        };

        // Table join
        adTable.join(purchaseTable,tableStreamJoiner)
                // Stream the joined data for downstream processing
                .toStream().to("adAttribution", Produced.with(Serdes.String(), adAttributionEventSerde));
    }
}
