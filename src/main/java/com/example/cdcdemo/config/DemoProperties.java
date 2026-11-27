package com.example.cdcdemo.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.NestedConfigurationProperty;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Data
@ConfigurationProperties(prefix = "demo")
public class DemoProperties {

    @NestedConfigurationProperty
    private Cassandra cassandra = new Cassandra();

    @NestedConfigurationProperty
    private Kafka kafka = new Kafka();

    @NestedConfigurationProperty
    private Loadgen loadgen = new Loadgen();

    @NestedConfigurationProperty
    private OpenSearch openSearch = new OpenSearch();

    @NestedConfigurationProperty
    private KafkaConnect kafkaConnect = new KafkaConnect();

    @NestedConfigurationProperty
    private Pulsar pulsar = new Pulsar();

    @Data
    public static class Cassandra {
        private String contactPoint;
        private int port;
        private String localDatacenter;
        private String keyspace;
        private String table;
        private String username;
        private String password;
    }

    @Data
    public static class Kafka {
        private String bootstrapServers;
        private String schemaRegistryUrl;
        private String eventsTopic;
        private String dataTopic;
    }

    // Separate keyspace/table/topic from Cassandra/Kafka above: the loadgen pod writes to its
    // own dedicated table (see k8s/loadgen.yaml), not the demo's own ks1.table1.
    @Data
    public static class Loadgen {
        private String keyspace;
        private String table;
        private String eventsTopic;
        private String dataTopic;
    }

    @Data
    public static class OpenSearch {
        private String url;
        private String index;
    }

    @Data
    public static class KafkaConnect {
        private String url;
        private List<String> connectors;
    }

    // The Pulsar benchmark pipeline (k8s/pulsar-bench) only exists on the public dataplane, so it
    // is off unless run.sh turns it on. Both URLs are REST: the broker admin API for topic stats
    // and the functions worker for the source and sink, which the brokers don't run.
    // A broker redirects (307) topic calls to the broker that owns the topic, by its pod name, so
    // run.sh forwards every broker pod; brokerAdminUrls maps pod name -> its local forward.
    @Data
    public static class Pulsar {
        private boolean enabled;
        private String adminUrl;
        private Map<String, String> brokerAdminUrls = new LinkedHashMap<>();
        private String functionsUrl;
        private String tenant;
        private String namespace;
        private String eventsTopic;
        private String dataTopic;
        private String source;
        private String sink;
        private String openSearchIndex;
    }
}
