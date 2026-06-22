package net.ldoin.resilium.definition;

import net.ldoin.resilium.api.Workflow;

public abstract class AbstractWorkflowDefinition implements WorkflowDefinition {

    @Override
    public final Workflow describe() {
        WorkflowTemplate template = WorkflowTemplate.define(getDefinitionId());
        configure(template);
        return template.build();
    }

    protected abstract void configure(WorkflowTemplate workflow);

}