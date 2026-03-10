package com.st.kafka.orderconsumer.customdeserializers;

import com.st.kafka.orderproducer.customserializers.Order;
import com.st.kafka.orderproducer.customserializers.OrderSerializer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class OrderConsumer {
    public static void main(String[] args) {
        Properties props = new Properties();
        // Required properties
        props.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, OrderDeserializer.class.getName());
        props.setProperty(ConsumerConfig.GROUP_ID_CONFIG, "OrderGroup");

        KafkaConsumer<String, Order>  consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList("OrderPartitionedTopic"));

        try {
            while (true) {
                ConsumerRecords<String, Order> records = consumer.poll(Duration.ofSeconds(10));
                for(ConsumerRecord<String, Order> record: records) {
                    Order order = record.value();
                    System.out.println("Customer Name: " + record.key());
                    System.out.println("Product: " + order.getProduct());
                    System.out.println("Quantity: " + order.getQuantity());
                    System.out.println("Partition Number: " + records.partitions());
                }
            }
        } finally {
            consumer.close();
        }


    }
}
