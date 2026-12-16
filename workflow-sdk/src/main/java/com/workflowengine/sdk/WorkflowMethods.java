package com.workflowengine.sdk;

import java.lang.annotation.Annotation;
import java.lang.reflect.Method;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Function;

/**
 * Finds signal and query methods on a workflow implementation.
 *
 * <p>Looks at the class and its interfaces. A duplicate name fails the task
 * when the workflow object is constructed. Methods are made accessible so a
 * handler on an interface can be invoked. No I/O. Not thread-safe; called
 * once per task on the workflow thread.
 */
final class WorkflowMethods {

    private WorkflowMethods() {
    }

    /**
     * Methods annotated with {@code annotation}, keyed by the name function.
     *
     * @param type workflow implementation; not null
     * @param annotation {@link SignalMethod} or {@link QueryMethod}
     * @param nameOf how to name one method; not null
     * @return immutable map; never null
     * @throws IllegalArgumentException if two methods share a name
     */
    static Map<String, Method> annotated(
            Class<?> type,
            Class<? extends Annotation> annotation,
            Function<Method, String> nameOf
    ) {
        Map<String, Method> found = new LinkedHashMap<>();
        for (Class<?> iface : type.getInterfaces()) {
            collect(iface.getDeclaredMethods(), annotation, nameOf, found);
        }
        collect(type.getDeclaredMethods(), annotation, nameOf, found);
        return Map.copyOf(found);
    }

    /**
     * Signal name from the annotation, or the method name.
     *
     * @param method annotated method
     * @return non-blank name
     */
    static String signalName(Method method) {
        SignalMethod annotation = method.getAnnotation(SignalMethod.class);
        return named(annotation == null ? "" : annotation.name(), method);
    }

    /**
     * Query name from the annotation, or the method name.
     *
     * @param method annotated method
     * @return non-blank name
     */
    static String queryName(Method method) {
        QueryMethod annotation = method.getAnnotation(QueryMethod.class);
        return named(annotation == null ? "" : annotation.name(), method);
    }

    private static String named(String annotated, Method method) {
        String name = annotated == null || annotated.isBlank() ? method.getName() : annotated;
        if (name.isBlank() || name.length() > 128) {
            throw new IllegalArgumentException("handler name must be 1..128 characters");
        }
        if (method.getParameterCount() > 1
                || (method.getParameterCount() == 1 && method.getParameterTypes()[0] != String.class)) {
            throw new IllegalArgumentException(method.getName() + " must take no arguments or one String");
        }
        return name;
    }

    private static void collect(
            Method[] methods,
            Class<? extends Annotation> annotation,
            Function<Method, String> nameOf,
            Map<String, Method> found
    ) {
        for (Method method : methods) {
            if (!method.isAnnotationPresent(annotation)) {
                continue;
            }
            String name = nameOf.apply(method);
            if (found.put(name, method) != null) {
                throw new IllegalArgumentException("duplicate " + annotation.getSimpleName() + " " + name);
            }
            method.setAccessible(true);
        }
    }
}
