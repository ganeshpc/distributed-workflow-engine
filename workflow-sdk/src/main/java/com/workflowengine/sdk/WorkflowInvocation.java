package com.workflowengine.sdk;

import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowTask;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;

/**
 * Runs one workflow function on the workflow thread and turns the outcome into commands.
 *
 * <p>The caller thread has already started this on a pooled {@code workflow-sdk-}
 * thread and is waiting in {@link ReplayDriver}. This type constructs the
 * workflow implementation, invokes its {@link WorkflowMethod}, and maps the
 * result: a normal return appends {@code COMPLETE_WORKFLOW}. A
 * {@link WorkflowFailure}, an uncaught {@link ActivityFailure}, or an uncaught
 * {@link ChildWorkflowFailure} appends {@code FAIL_WORKFLOW}.
 * {@link ContinueAsNew} appends {@code CONTINUE_AS_NEW}.
 * {@link CanceledFailure}, and a normal return while cancellation is still
 * visible, append {@code CANCEL_WORKFLOW}.
 * {@link UnsupportedWorkflowVersion} fails the workflow task with its message
 * and no commands. Any other exception becomes a workflow-task failure with
 * no commands. {@link DestroyWorkflowThreadError} means replay stopped at an
 * unresolved or mismatched command; the commands already recorded stay, and
 * nothing is closed.
 *
 * <p>Not thread-safe. One instance runs on one workflow thread and then is
 * discarded. The thread-local session is removed before the thread returns
 * to the pool. This class does not read a clock or touch I/O.
 */
final class WorkflowInvocation {

    private final ReplaySession session;
    private final Class<?> workflowClass;
    private final WorkflowTask task;

    /**
     * Binds the invocation to one task.
     *
     * @param session handshake for this task; not null
     * @param workflowClass implementation class; not null
     * @param task workflow task whose input is passed to the method; not null
     */
    WorkflowInvocation(ReplaySession session, Class<?> workflowClass, WorkflowTask task) {
        this.session = session;
        this.workflowClass = workflowClass;
        this.task = task;
    }

    /**
     * Constructs the workflow object and runs it until it returns, fails, or is stopped.
     */
    void run() {
        session.install();
        try {
            Constructor<?> constructor = workflowClass.getDeclaredConstructor();
            constructor.setAccessible(true);
            Object implementation = constructor.newInstance();
            session.bind(implementation,
                    WorkflowMethods.annotated(workflowClass, SignalMethod.class, WorkflowMethods::signalName),
                    WorkflowMethods.annotated(workflowClass, QueryMethod.class, WorkflowMethods::queryName));
            Method method = workflowMethod(workflowClass);
            Object result;
            try {
                result = method.invoke(implementation, arguments(method));
            } catch (InvocationTargetException ex) {
                handle(ex.getCause());
                return;
            }
            if (session.failure() != null) {
                return;
            }
            if (session.queryName() != null) {
                session.answerQuery();
                return;
            }
            complete(method, result);
        } catch (DestroyWorkflowThreadError ignored) {
            if (session.queryName() != null) {
                session.answerQuery();
            }
        } catch (Throwable ex) {
            session.finishFailure(describe(ex), ex);
        } finally {
            session.clear();
            session.ensureFinished();
        }
    }

    /**
     * Maps a reflective failure from the workflow method.
     *
     * @param cause the exception the method threw; may be null
     */
    private void handle(Throwable cause) {
        if (cause instanceof DestroyWorkflowThreadError) {
            if (session.queryName() != null) {
                session.answerQuery();
            }
            return;
        }
        if (session.queryName() != null && (cause instanceof WorkflowFailure
                || cause instanceof ActivityFailure
                || cause instanceof ChildWorkflowFailure
                || cause instanceof ContinueAsNew
                || cause instanceof CanceledFailure)) {
            session.answerQuery();
            return;
        }
        if (cause instanceof ContinueAsNew continued) {
            close(WorkflowCommand.continueAsNew(continued.getInputJson()));
            return;
        }
        if (cause instanceof UnsupportedWorkflowVersion unsupported) {
            session.finishFailure(unsupported.getMessage(), unsupported);
            return;
        }
        if (cause instanceof CanceledFailure) {
            close(WorkflowCommand.cancel());
            return;
        }
        if (cause instanceof WorkflowFailure failure) {
            close(WorkflowCommand.failWorkflow(failure.getError()));
            return;
        }
        if (cause instanceof ActivityFailure failure) {
            close(WorkflowCommand.failWorkflow(failure.getError()));
            return;
        }
        if (cause instanceof ChildWorkflowFailure failure) {
            close(WorkflowCommand.failWorkflow(failure.getError()));
            return;
        }
        Throwable reported = cause == null ? new IllegalStateException("workflow method failed") : cause;
        session.finishFailure(describe(reported), reported);
    }

    /**
     * Appends {@code COMPLETE_WORKFLOW} for a normal return.
     *
     * @param method the workflow method
     * @param result its return value; null for {@code void} or a null string
     */
    private void complete(Method method, Object result) {
        if (session.cancelRequested()) {
            close(WorkflowCommand.cancel());
            return;
        }
        Class<?> type = method.getReturnType();
        if (type == void.class) {
            close(WorkflowCommand.completeWorkflow(null));
            return;
        }
        if (type == String.class) {
            close(WorkflowCommand.completeWorkflow((String) result));
            return;
        }
        session.finishFailure("workflow method must return String or void", null);
    }

    /**
     * Appends a closing command unless replay already stopped.
     *
     * @param command complete or fail command
     */
    private void close(WorkflowCommand command) {
        try {
            session.addClosing(command);
        } catch (RuntimeException ex) {
            session.finishFailure(describe(ex), ex);
        }
    }

    /**
     * Arguments for {@code method}: none, or the workflow input JSON.
     *
     * @param method workflow method
     * @return the argument array
     */
    private Object[] arguments(Method method) {
        return switch (method.getParameterCount()) {
            case 0 -> new Object[0];
            case 1 -> {
                if (method.getParameterTypes()[0] != String.class) {
                    throw new IllegalArgumentException("workflow method takes a String input or no arguments");
                }
                yield new Object[] {task.workflowInputJson()};
            }
            default -> throw new IllegalArgumentException("workflow method takes a String input or no arguments");
        };
    }

    /**
     * Finds the single {@link WorkflowMethod} on {@code type}.
     *
     * @param type workflow implementation
     * @return the method to invoke
     */
    static Method workflowMethod(Class<?> type) {
        Method found = null;
        for (Class<?> iface : type.getInterfaces()) {
            for (Method method : iface.getDeclaredMethods()) {
                if (method.isAnnotationPresent(WorkflowMethod.class)) {
                    found = one(found, method);
                }
            }
        }
        for (Method method : type.getDeclaredMethods()) {
            if (method.isAnnotationPresent(WorkflowMethod.class)) {
                found = one(found, method);
            }
        }
        if (found == null) {
            throw new IllegalArgumentException("no @WorkflowMethod on " + type.getName());
        }
        found.setAccessible(true);
        return found;
    }

    /**
     * Rejects a second workflow method.
     *
     * @param found method already seen, or null
     * @param method next annotated method
     * @return {@code method} when it is the first
     */
    private static Method one(Method found, Method method) {
        if (found != null) {
            throw new IllegalArgumentException("more than one @WorkflowMethod");
        }
        return method;
    }

    /**
     * Failure text for an unexpected exception: class name and message.
     *
     * @param failure the exception; not null
     * @return a single line with no stack trace
     */
    static String describe(Throwable failure) {
        String message = failure.getMessage();
        if (message == null || message.isBlank()) {
            return failure.getClass().getName();
        }
        return failure.getClass().getName() + ": " + message;
    }
}
