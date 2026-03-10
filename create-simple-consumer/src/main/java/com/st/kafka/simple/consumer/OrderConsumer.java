package com.st.kafka.simple.consumer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

// No rebalancing , not belongs to any group
// Rare requirement
public class OrderConsumer {
    public static void main(String[] args) {
        Properties props = new Properties();
        // Required properties
        props.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, IntegerDeserializer.class.getName());
        props.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        KafkaConsumer<String, Integer>  consumer = new KafkaConsumer<>(props);
        List<PartitionInfo> partitionInfos = consumer.partitionsFor("SimpleTopic");
//        consumer.subscribe(Collections.singletonList("OrderTopic-1")); // Instead of this

        ArrayList<TopicPartition> partitions =  new ArrayList<>();
        for(PartitionInfo info: partitionInfos) {
            System.out.println(info.partition());
            partitions.add(new TopicPartition("SimpleTopic", info.partition()));
        }
        consumer.assign(partitions);

        ConsumerRecords<String, Integer> orders = consumer.poll(Duration.ofSeconds(10));
        for(ConsumerRecord<String, Integer> order: orders) {
            System.out.println("Product Name: " + order.key());
            System.out.println("Quantity: " + order.value());
        }
        consumer.close();
    }
}
