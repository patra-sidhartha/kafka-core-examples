package com.st.kafka.cg.rebalance;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.*;

public class ConsumerRebalanceListenerTest {
    public static void main(String[] args) {
        Properties props = new Properties();
        // Required properties
        props.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, IntegerDeserializer.class.getName());
        props.setProperty(ConsumerConfig.GROUP_ID_CONFIG, "OrderGroup");
        props.setProperty("auto.commit.offset", "false");

//        props.setProperty(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, "1012211");
//        props.setProperty(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, "200");  // in ms
//        props.setProperty(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "1000"); // Heart Beat should be 1/3rd of session timeout
//        props.setProperty(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "3000"); // If we will not send it in that time means kafka will consider this consumer as dead state

        // 30 Partitions, 5 Consumers, 6MB -1 2MB
//        props.setProperty(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, "1MB"); // By default 1 MB
//        props.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
//        props.setProperty(ConsumerConfig.CLIENT_ID_CONFIG, "order-consumer"); // Used by Broker for logging, metrics and cota alloacation
//        props.setProperty(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "12");

        props.setProperty(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, RoundRobinAssignor.class.getName()); // Default:  RangeAssignor.class.getName()



        Map<TopicPartition, OffsetAndMetadata> currentOffsets = new HashMap<>();

        KafkaConsumer<String, Integer> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList("OrderTopic-1"));

        class RebalanceHandler implements ConsumerRebalanceListener {

            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> collection) {
                consumer.commitSync(currentOffsets);
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> collection) {

            }
        }
        try {
            while (true) {
                ConsumerRecords<String, Integer> records = consumer.poll(Duration.ofSeconds(10));
                int count = 0;
                for (ConsumerRecord<String, Integer> record : records) {
                    System.out.println("Product Name: " + record.key());
                    System.out.println("Quantity: " + record.value());

                    currentOffsets.put(
                            new TopicPartition(record.topic(), record.partition()),
                            new OffsetAndMetadata(record.offset() + 1));

                    if (count % 10 == 0) {
                        consumer.commitAsync(currentOffsets,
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
