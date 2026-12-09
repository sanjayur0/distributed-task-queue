package com.sanjay.taskqueue.worker;

import com.sanjay.taskqueue.model.Task;

@FunctionalInterface
public interface TaskHandler {
    void handle(Task task) throws Exception;
}
