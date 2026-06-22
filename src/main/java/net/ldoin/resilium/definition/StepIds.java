package net.ldoin.resilium.definition;

final class StepIds {

    private StepIds() {
    }

    static String defaultId(Class<?> type) {
        String name = type.getSimpleName();
        StringBuilder builder = new StringBuilder();
        for (int i = 0; i < name.length(); i++) {
            char current = name.charAt(i);
            if (Character.isUpperCase(current) && i > 0) {
                builder.append('-');
            }

            builder.append(Character.toLowerCase(current));
        }

        return builder.toString();
    }

    static String resolve(Class<? extends WorkflowStepDefinition> stepClass) {
        try {
            return stepClass.getDeclaredConstructor().newInstance().getStepId();
        } catch (ReflectiveOperationException ignored) {
            return defaultId(stepClass);
        }
    }
}