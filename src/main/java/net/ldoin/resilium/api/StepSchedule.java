package net.ldoin.resilium.api;

import java.time.Instant;

@FunctionalInterface
public interface StepSchedule {

    Instant resolve(WorkflowContext context);

}