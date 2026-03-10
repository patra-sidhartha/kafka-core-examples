package com.st.kafka.streamsdemo;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.KStream;

import java.util.Properties;

public class DataFlowStreamWithFilter {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "streams-data-flow");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());

        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, String> stream = builder.stream("streams-dataflow-input");

        // Processing Logic
//        stream.foreach((key, value) -> System.out.println("Key: " + key + " Value: " + value));
//        stream.to("streams-dataflow-output");

        // With Filter
        stream.foreach((key, value) -> System.out.println("Key: " + key + " Value: " + value));
        KStream<String, String> filterStream = stream.filter((key, value) -> value.contains("token"));
        filterStream.to("streams-dataflow-output");

        // Same as above
//        stream.filter((key, value) -> value.contains("token")).to("streams-dataflow-output");

        Topology topology = builder.build();
        System.out.println(topology.describe());

        KafkaStreams kafkaStreams = new KafkaStreams(topology, props);
        kafkaStreams.start();

        Runtime.getRuntime().addShutdownHook(new Thread(kafkaStreams::close));

    }
}
