package com.sanjay.taskqueue.worker;

import com.sanjay.taskqueue.model.Task;

import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class TaskHandlerRegistry {

    private final Map<String, TaskHandler> handlers = new ConcurrentHashMap<>();

    public void register(String taskName, TaskHandler handler) {
        handlers.put(key(taskName), handler);
    }

    public void handle(Task task) throws Exception {
        TaskHandler handler = handlers.get(key(task.getName()));

        if (handler == null) {
            throw new IllegalArgumentException(
                    "No handler registered for task: " + task.getName());
        }

        handler.handle(task);
    }

    public static TaskHandlerRegistry withDefaults() {
        TaskHandlerRegistry registry = new TaskHandlerRegistry();

        registry.register("SendEmail", task -> {
            Thread.sleep(3000); // simulate work
            System.out.println("Email sent for task " + task.getId());
        });

        registry.register("FailTask", task -> {
            throw new RuntimeException("FailTask always fails");
        });

        return registry;
    }

    private static String key(String name) {
        return name.toLowerCase(Locale.ROOT);
    }
}
