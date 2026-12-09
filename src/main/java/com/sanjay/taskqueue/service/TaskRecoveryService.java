package com.sanjay.taskqueue.service;

import com.sanjay.taskqueue.model.Task;
import com.sanjay.taskqueue.queue.TaskQueue;
import com.sanjay.taskqueue.repository.TaskRepository;

import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class TaskRecoveryService {
    private final TaskRepository repository;
    private final TaskQueue queue;
    private final ScheduledExecutorService scheduler;
    private final int timeoutSeconds;

    public TaskRecoveryService(TaskRepository repository, TaskQueue queue, int timeoutSeconds) {
        this.repository = repository;
        this.queue = queue;
        this.timeoutSeconds = timeoutSeconds;
        this.scheduler = Executors.newSingleThreadScheduledExecutor();
    }

    public void start() {
        System.out.println("Task recovery service started.");
        scheduler.scheduleAtFixedRate(this::recoverTasks, 10, 10, TimeUnit.SECONDS);
    }

    private void recoverTasks() {
        try {
            
            List<Task> recovered =
                    repository.recoverStuckTasksAndFailExecutions(timeoutSeconds);

            if (recovered.isEmpty()) {
                return;
            }

            System.out.println("Recovered " + recovered.size() + " stuck task(s).");

            for (Task task : recovered) {
                queue.addTask(task);
            }
        } catch (Exception e) {
            System.err.println("Task recovery failed: " + e.getMessage());
        }
    }

    public void stop() {
        scheduler.shutdownNow();
        System.out.println("Task recovery service stopped.");
    }
}
