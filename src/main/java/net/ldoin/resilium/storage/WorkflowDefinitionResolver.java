package net.ldoin.resilium.storage;

import net.ldoin.resilium.api.Workflow;

@FunctionalInterface
public interface WorkflowDefinitionResolver {

    Workflow resolve(String workflowId);

}