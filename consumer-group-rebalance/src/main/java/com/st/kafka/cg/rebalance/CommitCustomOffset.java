package com.st.kafka.cg.rebalance;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.Properties;

public class CommitCustomOffset {
    public static void main(String[] args) {
        Properties props = new Properties();
        // Required properties
        props.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, IntegerDeserializer.class.getName());
        props.setProperty(ConsumerConfig.GROUP_ID_CONFIG, "OrderGroup");
        props.setProperty("auto.commit.offset", "false");

        KafkaConsumer<String, Integer> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList("OrderTopic-1"));

        try {
            while (true) {
                ConsumerRecords<String, Integer> records = consumer.poll(Duration.ofSeconds(10));
                int count = 0;
                for (ConsumerRecord<String, Integer> record : records) {
                    System.out.println("Product Name: " + record.key());
                    System.out.println("Quantity: " + record.value());

                    if (count % 10 == 0) {
                        consumer.commitAsync(Collections.singletonMap(
                                        new TopicPartition(record.topic(), record.partition()),
                                        new OffsetAndMetadata(record.offset() + 1)),
                                new OffsetCommitCallback() {
                                    @Override
                                    public void onComplete(Map<TopicPartition, OffsetAndMetadata> offSets, Exception ex) {
                                        if (ex != null) {
                                            System.out.println("Commit failed for offset: " + offSets);
                                        }
                                    }
                                });
                        count++;
                    }
                }
            }
        } catch(Exception exe){
            exe.printStackTrace();
        }finally{
            consumer.close();
        }
    }
}
