package net.ldoin.resilium.api;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

public class WorkflowData {

    private final Map<String, String> values;

    public WorkflowData() {
        this.values = new LinkedHashMap<>();
    }

    public WorkflowData(Map<String, String> values) {
        this.values = new LinkedHashMap<>(Objects.requireNonNull(values, "Values cannot be null"));
    }

    public synchronized WorkflowData put(String key, String value) {
        values.put(requireKey(key), value);
        return this;
    }

    public synchronized WorkflowData putAll(Map<String, String> data) {
        Objects.requireNonNull(data, "Data cannot be null");
        data.forEach(this::put);
        return this;
    }

    public synchronized Optional<String> get(String key) {
        return Optional.ofNullable(values.get(requireKey(key)));
    }

    public Optional<Integer> getInt(String key) {
        return get(key).map(Integer::parseInt);
    }

    public Optional<Long> getLong(String key) {
        return get(key).map(Long::parseLong);
    }

    public Optional<Boolean> getBoolean(String key) {
        return get(key).map(Boolean::parseBoolean);
    }

    public synchronized String getRequired(String key) {
        String value = values.get(requireKey(key));
        if (value == null) {
            throw new IllegalStateException("Workflow data key is missing: " + key);
        }

        return value;
    }

    public int getRequiredInt(String key) {
        return Integer.parseInt(getRequired(key));
    }

    public long getRequiredLong(String key) {
        return Long.parseLong(getRequired(key));
    }

    public boolean getRequiredBoolean(String key) {
        return Boolean.parseBoolean(getRequired(key));
    }

    public synchronized boolean contains(String key) {
        return values.containsKey(requireKey(key));
    }

    public synchronized WorkflowData remove(String key) {
        values.remove(requireKey(key));
        return this;
    }

    public synchronized Map<String, String> asMap() {
        return Collections.unmodifiableMap(new LinkedHashMap<>(values));
    }

    private String requireKey(String key) {
        return Objects.requireNonNull(key, "Key cannot be null");
    }
}