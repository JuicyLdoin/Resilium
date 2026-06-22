package net.ldoin.resilium.definition;

import net.ldoin.resilium.api.Workflow;

public interface WorkflowDefinition {

    String getDefinitionId();

    Workflow describe();

}