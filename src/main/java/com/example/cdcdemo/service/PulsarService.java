package com.example.cdcdemo.service;

import com.example.cdcdemo.config.DemoProperties;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Reads the Pulsar side of the pipeline over REST, the same calls used by hand in
 * k8s/pulsar-bench: broker topic stats for the events and data topics, and the functions worker's
 * status for the Cassandra source and the OpenSearch sink. REST keeps this to plain HTTP
 * port-forwards; a binary Pulsar client would need every broker reachable, like Kafka does.
 */
@Service
@RequiredArgsConstructor
public class PulsarService {

    private final DemoProperties props;
    private final OpenSearchService openSearchService;
    private final HttpClient http = HttpClient.newHttpClient();
    private final ObjectMapper mapper = new ObjectMapper();

    public boolean enabled() {
        return props.getPulsar().isEnabled();
    }

    /** Every stage of the Pulsar pipeline in one call, for the Pulsar Flow tab. */
    public Map<String, Object> pipeline() {
        DemoProperties.Pulsar p = props.getPulsar();
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("enabled", p.isEnabled());
        if (!p.isEnabled()) {
            return result;
        }
        Map<String, Object> eventsTopic = topicStats(p.getEventsTopic());
        Map<String, Object> source = functionStatus("source", p.getSource());
        Map<String, Object> dataTopic = topicStats(p.getDataTopic());
        Map<String, Object> sink = functionStatus("sink", p.getSink());
        result.put("eventsTopic", eventsTopic);
        result.put("source", source);
        result.put("dataTopic", dataTopic);
        result.put("sink", sink);
        result.put("openSearch", indexCount());

        List<String> warnings = new ArrayList<>();
        strayConsumers(eventsTopic, source, "Cassandra source").ifPresent(warnings::add);
        strayConsumers(dataTopic, sink, "OpenSearch sink").ifPresent(warnings::add);
        result.put("warnings", warnings);
        return result;
    }

    // Under the thread runtime, stopping or restarting an instance can leave its consumer thread
    // running inside the functions worker. The topic then shows more consumers than the function
    // has running instances; on a Key_Shared subscription the stray one also holds keys, so the
    // new instance stalls. Only a worker restart clears it. Counts all subscriptions on the topic,
    // since the function is its only reader.
    private static Optional<String> strayConsumers(Map<String, Object> topic, Map<String, Object> fn, String label) {
        if (!Boolean.TRUE.equals(topic.get("found")) || !Boolean.TRUE.equals(fn.get("found"))) {
            return Optional.empty();
        }
        int consumers = 0;
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> subs = (List<Map<String, Object>>) topic.get("subscriptions");
        for (Map<String, Object> sub : subs) {
            consumers += (Integer) sub.get("consumers");
        }
        int running = (Integer) fn.get("numRunning");
        if (consumers <= running) {
            return Optional.empty();
        }
        return Optional.of(consumers + " consumer" + (consumers == 1 ? "" : "s") + " on "
                + topic.get("topic") + " but the " + label + " has " + running
                + " running instance" + (running == 1 ? "" : "s")
                + ": a stopped instance is still attached inside the functions worker.");
    }

    public Map<String, Object> getDocument(String id) throws Exception {
        return openSearchService.getDocument(props.getPulsar().getOpenSearchIndex(), id);
    }

    public Map<String, Object> topicStats(String topic) {
        DemoProperties.Pulsar p = props.getPulsar();
        Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("topic", "persistent://" + p.getTenant() + "/" + p.getNamespace() + "/" + topic);
        try {
            HttpResponse<String> response = getFollowingBrokerRedirect(p.getAdminUrl() + "/admin/v2/persistent/"
                    + p.getTenant() + "/" + p.getNamespace() + "/" + topic + "/stats");
            entry.put("reachable", true);
            if (response.statusCode() != 200) {
                entry.put("found", false);
                entry.put("error", "HTTP " + response.statusCode());
                return entry;
            }
            JsonNode root = mapper.readTree(response.body());
            entry.put("found", true);
            entry.put("msgRateIn", root.path("msgRateIn").asDouble());
            entry.put("msgRateOut", root.path("msgRateOut").asDouble());
            entry.put("msgInCounter", root.path("msgInCounter").asLong());
            entry.put("publishers", root.path("publishers").size());

            List<Map<String, Object>> subscriptions = new ArrayList<>();
            root.path("subscriptions").fields().forEachRemaining(sub -> {
                Map<String, Object> s = new LinkedHashMap<>();
                s.put("name", sub.getKey());
                s.put("type", sub.getValue().path("type").asText(null));
                s.put("consumers", sub.getValue().path("consumers").size());
                s.put("backlog", sub.getValue().path("msgBacklog").asLong());
                subscriptions.add(s);
            });
            entry.put("subscriptions", subscriptions);
        } catch (Exception e) {
            entry.put("reachable", false);
            entry.put("error", describe(e));
        }
        return entry;
    }

    private Map<String, Object> functionStatus(String kind, String name) {
        DemoProperties.Pulsar p = props.getPulsar();
        Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("name", name);
        entry.put("type", kind);
        try {
            HttpResponse<String> response = get(p.getFunctionsUrl() + "/admin/v3/" + kind + "/"
                    + p.getTenant() + "/" + p.getNamespace() + "/" + name + "/status");
            entry.put("reachable", true);
            if (response.statusCode() != 200) {
                entry.put("found", false);
                entry.put("error", "HTTP " + response.statusCode());
                return entry;
            }
            JsonNode root = mapper.readTree(response.body());
            entry.put("found", true);
            entry.put("numRunning", root.path("numRunning").asInt());
            entry.put("numInstances", root.path("numInstances").asInt());

            List<Map<String, Object>> instances = new ArrayList<>();
            for (JsonNode instance : root.path("instances")) {
                JsonNode status = instance.path("status");
                Map<String, Object> i = new LinkedHashMap<>();
                i.put("id", instance.path("instanceId").asInt());
                i.put("running", status.path("running").asBoolean());
                i.put("restarts", status.path("numRestarts").asLong());
                // Sources count records handed to Pulsar; sinks count records written out.
                i.put("processed", kind.equals("source")
                        ? status.path("numWritten").asLong()
                        : status.path("numWrittenToSink").asLong());
                long last = status.path("lastReceivedTime").asLong();
                i.put("lastReceivedAt", last > 0 ? java.time.Instant.ofEpochMilli(last).toString() : null);
                String error = status.path("error").asText("");
                if (!error.isEmpty()) {
                    i.put("error", error.length() > 400 ? error.substring(0, 400) + "..." : error);
                }
                instances.add(i);
            }
            entry.put("instances", instances);
        } catch (Exception e) {
            entry.put("reachable", false);
            entry.put("error", describe(e));
        }
        return entry;
    }

    private Map<String, Object> indexCount() {
        try {
            return openSearchService.indexStats(props.getPulsar().getOpenSearchIndex());
        } catch (Exception e) {
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("index", props.getPulsar().getOpenSearchIndex());
            entry.put("error", describe(e));
            return entry;
        }
    }

    /**
     * Topic calls answer 307 unless they hit the owning broker, pointing at
     * http://cdc-bench-broker-N.cdc-bench-broker...:8080/..., which doesn't resolve locally.
     * Swap that host for the broker's own port-forward and retry once.
     */
    private HttpResponse<String> getFollowingBrokerRedirect(String url) throws Exception {
        HttpResponse<String> response = get(url);
        if (response.statusCode() != 307) {
            return response;
        }
        URI location = URI.create(response.headers().firstValue("Location").orElseThrow());
        String brokerPod = location.getHost().split("\\.", 2)[0];
        String localBase = props.getPulsar().getBrokerAdminUrls().get(brokerPod);
        if (localBase == null) {
            return response;
        }
        String pathAndQuery = location.getRawPath() + (location.getRawQuery() == null ? "" : "?" + location.getRawQuery());
        return get(localBase + pathAndQuery);
    }

    // A refused connection (say, a port-forward that died with its pod) throws with no message,
    // which would reach the UI as "error": null.
    private static String describe(Exception e) {
        return e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
    }

    private HttpResponse<String> get(String url) throws Exception {
        return http.send(
                HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(4)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }
}
