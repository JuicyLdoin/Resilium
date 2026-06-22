package net.ldoin.resilium.storage;

import net.ldoin.resilium.api.StepEntry;

import java.util.List;

public interface StepEntryStorageProvider {

    void create(String workflowId, List<StepEntry> steps);

    void replace(String workflowId, List<StepEntry> steps);

    void update(String workflowId, StepEntry stepEntry);

    List<StoredStepEntry> restore(String workflowId);

    void delete(String workflowId);

}