package com.sanjay.taskqueue.scheduler;

import com.sanjay.taskqueue.model.Task;
import com.sanjay.taskqueue.queue.TaskQueue;
import com.sanjay.taskqueue.repository.TaskRepository;

import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;


public class RetryPoller {

    private final TaskRepository repository;
    private final TaskQueue queue;
    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor();

    public RetryPoller(TaskRepository repository, TaskQueue queue) {
        this.repository = repository;
        this.queue = queue;
    }

    public void start() {
        System.out.println("Retry poller started.");
        scheduler.scheduleWithFixedDelay(this::pollDueRetries, 1, 1, TimeUnit.SECONDS);
    }

    private void pollDueRetries() {
        try {
            List<Task> due = repository.claimDueRetries();

            for (Task task : due) {
                System.out.println(
                        task.getName() + " retry delay completed. Added back to queue.");
                queue.addTask(task);
            }
        } catch (Exception e) {
            System.err.println("Retry poller failed: " + e.getMessage());
        }
    }

    public void stop() {
        scheduler.shutdownNow();
        System.out.println("Retry poller stopped.");
    }
}
