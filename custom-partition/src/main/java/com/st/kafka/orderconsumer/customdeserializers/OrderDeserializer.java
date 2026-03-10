package com.st.kafka.orderconsumer.customdeserializers;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.st.kafka.orderproducer.customserializers.Order;
import org.apache.kafka.common.serialization.Deserializer;

import java.io.IOException;

public class OrderDeserializer implements Deserializer<Order> {
    @Override
    public Order deserialize(String topic, byte[] data) {
        ObjectMapper mapper = new ObjectMapper();
        Order order = null;
        try {
            order = mapper.readValue(data, Order.class);
        } catch (IOException e) {
            e.printStackTrace();
            throw new RuntimeException(e);
        }
        return order;
    }
}
