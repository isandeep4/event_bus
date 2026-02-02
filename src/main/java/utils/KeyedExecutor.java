package utils;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.function.Supplier;

public class KeyedExecutor {
    private final Executor[] executor;

    public KeyedExecutor(int threads) {
        executor = new Executor[threads];
        for (int i = 0; i < threads; i++) {
            executor[i] = Executors.newSingleThreadExecutor();
        }
    }

    public CompletionStage<Void> submit(String topicId, Runnable task) {
        return CompletableFuture.runAsync(task, executor[topicId.hashCode() % executor.length]);
    }

    public <T> CompletionStage<T> get(String topicId, final Supplier<T> task) {
        return CompletableFuture.supplyAsync(task, executor[topicId.hashCode() % executor.length]);
    }
}
