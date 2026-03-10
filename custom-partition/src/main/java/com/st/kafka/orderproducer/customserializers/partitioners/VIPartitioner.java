package com.st.kafka.orderproducer.customserializers.partitioners;

import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.utils.Utils;

import java.util.List;
import java.util.Map;

public class VIPartitioner implements Partitioner {
    @Override
    public int partition(String topic, Object key, byte[] keyBytes, Object value, byte[] valueBytes, Cluster cluster) {
        List<PartitionInfo> partitionInfos = cluster.availablePartitionsForTopic(topic);
        if(((String)key).equals("Sid")) {
            return 5; // partition number only for Demo else it will return using below
        }
//        return Math.abs(key.hashCode()) % partitionInfos.size();
        return Utils.murmur2(keyBytes)%partitionInfos.size()-1; // murmur2 is a hashing algorithm
    }

    @Override
    public void close() {

    }

    @Override
    public void configure(Map<String, ?> map) {
        // We can configure here also
    }
}
