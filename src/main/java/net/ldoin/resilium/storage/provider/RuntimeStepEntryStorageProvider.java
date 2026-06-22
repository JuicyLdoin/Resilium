package net.ldoin.resilium.storage.provider;

import net.ldoin.resilium.api.StepEntry;
import net.ldoin.resilium.storage.StepEntryStorageProvider;
import net.ldoin.resilium.storage.StoredStepEntry;
import net.ldoin.resilium.storage.support.WorkflowStorageSupport;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class RuntimeStepEntryStorageProvider implements StepEntryStorageProvider {

    private final Map<String, Map<String, StoredStepEntry>> stepsByWorkflow = new ConcurrentHashMap<>();

    @Override
    public void create(String workflowId, List<StepEntry> steps) {
        replace(workflowId, steps);
    }

    @Override
    public void replace(String workflowId, List<StepEntry> steps) {
        Map<String, StoredStepEntry> stored = new ConcurrentHashMap<>();
        for (StepEntry step : steps) {
            stored.put(step.getId(), WorkflowStorageSupport.toStoredStepEntry(step));
        }

        stepsByWorkflow.put(workflowId, stored);
    }

    @Override
    public void update(String workflowId, StepEntry stepEntry) {
        stepsByWorkflow.computeIfAbsent(workflowId, ignored -> new ConcurrentHashMap<>())
                .put(stepEntry.getId(), WorkflowStorageSupport.toStoredStepEntry(stepEntry));
    }

    @Override
    public List<StoredStepEntry> restore(String workflowId) {
        return new ArrayList<>(stepsByWorkflow.getOrDefault(workflowId, Map.of()).values());
    }

    @Override
    public void delete(String workflowId) {
        stepsByWorkflow.remove(workflowId);
    }
}