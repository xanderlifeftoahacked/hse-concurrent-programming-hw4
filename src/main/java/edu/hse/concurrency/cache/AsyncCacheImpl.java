package edu.hse.concurrency.cache;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;

public class AsyncCacheImpl<K, V> implements AsyncCache<K, V> {

    private final Object lock = new Object();
    private final Map<K, Entry<V>> values = new HashMap<>();
    private final Map<K, Attempt> attempts = new HashMap<>();
    private final CacheLoader<K, V> loader;
    private final LongSupplier nanoTime;
    private final long freshNanos;
    private final long totalNanos;
    private final long loadTimeoutNanos;
    private final ThreadPoolExecutor executor;
    private final ScheduledThreadPoolExecutor scheduler;
    private final AtomicInteger threadIds = new AtomicInteger();
    private boolean closed;

    public AsyncCacheImpl(CacheConfig config, CacheLoader<K, V> loader) {
        this(config, loader, System::nanoTime);
    }

    public AsyncCacheImpl(CacheConfig config, CacheLoader<K, V> loader, LongSupplier nanoTime) {
        Objects.requireNonNull(config, "config");
        this.loader = Objects.requireNonNull(loader, "loader");
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
        freshNanos = config.freshTtl().toNanos();
        totalNanos = freshNanos + config.staleTtl().toNanos();
        loadTimeoutNanos = config.loadTimeout().toNanos();
        executor = new ThreadPoolExecutor(config.workers(), config.workers(), 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(config.queueCapacity()), threadFactory("cache-worker-"),
                new ThreadPoolExecutor.AbortPolicy());
        scheduler = new ScheduledThreadPoolExecutor(1, threadFactory("cache-timer-"));
        scheduler.setRemoveOnCancelPolicy(true);
        scheduler.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    }

    @Override
    public CompletableFuture<V> get(K key) {
        Objects.requireNonNull(key, "key");
        synchronized (lock) {
            if (closed) {
                return CompletableFuture.failedFuture(new IllegalStateException("Cache is closed"));
            }
            Entry<V> entry = values.get(key);
            long age = entry == null ? 0 : nanoTime.getAsLong() - entry.published;
            if (entry != null && age < freshNanos) {
                return CompletableFuture.completedFuture(entry.value);
            }

            Attempt current = attempts.get(key);
            if (entry != null && age < totalNanos) {
                if (current == null) {
                    startLocked(key, null);
                }
                return CompletableFuture.completedFuture(entry.value);
            }
            if (current != null) {
                if (current.expired) {
                    return CompletableFuture.failedFuture(new TimeoutException());
                }
                CompletableFuture<V> result = new CompletableFuture<>();
                current.waiters.add(result);
                return result;
            }

            CompletableFuture<V> result = new CompletableFuture<>();
            return startLocked(key, result);
        }
    }

    @Override
    public void close() {
        List<CompletableFuture<V>> pending = new ArrayList<>();
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            for (Attempt attempt : attempts.values()) {
                attempt.done = true;
                if (attempt.timer != null) {
                    attempt.timer.cancel(false);
                }
                pending.addAll(attempt.waiters);
                attempt.waiters.clear();
            }
            attempts.clear();
        }
        executor.shutdownNow();
        scheduler.shutdownNow();
        IllegalStateException error = new IllegalStateException("Cache is closed");
        for (CompletableFuture<V> future : pending) {
            future.completeExceptionally(error);
        }
    }

    private CompletableFuture<V> startLocked(K key, CompletableFuture<V> waiter) {
        Attempt attempt = new Attempt(key);
        if (waiter != null) {
            attempt.waiters.add(waiter);
        }
        attempts.put(key, attempt);
        try {
            attempt.timer = scheduler.schedule(() -> expire(attempt), loadTimeoutNanos, TimeUnit.NANOSECONDS);
            executor.execute(attempt.task);
        } catch (RejectedExecutionException error) {
            attempts.remove(key);
            attempt.done = true;
            if (attempt.timer != null) {
                attempt.timer.cancel(false);
            }
            return waiter == null ? null : CompletableFuture.failedFuture(error);
        }
        return waiter;
    }

    private void run(Attempt attempt) {
        synchronized (lock) {
            if (attempt.done) {
                return;
            }
            if (attempt.expired) {
                attempt.done = true;
                attempts.remove(attempt.key);
                return;
            }
            attempt.started = true;
        }

        CompletionStage<V> stage;
        try {
            stage = loader.load(attempt.key, this);
            if (stage == null) {
                throw new NullPointerException("Loader returned null stage");
            }
        } catch (Exception error) {
            fail(attempt, unwrap(error));
            return;
        }
        stage.whenComplete((value, error) -> {
            if (error != null) {
                fail(attempt, unwrap(error));
            } else if (value == null) {
                fail(attempt, new NullPointerException("Loader returned null value"));
            } else {
                succeed(attempt, value);
            }
        });
    }

    private void succeed(Attempt attempt, V value) {
        List<CompletableFuture<V>> waiters;
        synchronized (lock) {
            if (attempt.done) {
                return;
            }
            attempt.done = true;
            attempts.remove(attempt.key);
            if (attempt.timer != null) {
                attempt.timer.cancel(false);
            }
            if (attempt.expired || closed) {
                return;
            }
            values.put(attempt.key, new Entry<>(value, nanoTime.getAsLong()));
            waiters = new ArrayList<>(attempt.waiters);
            attempt.waiters.clear();
        }
        for (CompletableFuture<V> waiter : waiters) {
            waiter.complete(value);
        }
    }

    private void fail(Attempt attempt, Throwable error) {
        List<CompletableFuture<V>> waiters;
        synchronized (lock) {
            if (attempt.done) {
                return;
            }
            attempt.done = true;
            attempts.remove(attempt.key);
            if (attempt.timer != null) {
                attempt.timer.cancel(false);
            }
            if (attempt.expired || closed) {
                return;
            }
            waiters = new ArrayList<>(attempt.waiters);
            attempt.waiters.clear();
        }
        for (CompletableFuture<V> waiter : waiters) {
            waiter.completeExceptionally(error);
        }
    }

    private void expire(Attempt attempt) {
        List<CompletableFuture<V>> waiters;
        synchronized (lock) {
            if (attempt.done || closed) {
                return;
            }
            attempt.expired = true;
            if (!attempt.started && executor.remove(attempt.task)) {
                attempt.done = true;
                attempts.remove(attempt.key);
            }
            waiters = new ArrayList<>(attempt.waiters);
            attempt.waiters.clear();
        }
        TimeoutException error = new TimeoutException();
        for (CompletableFuture<V> waiter : waiters) {
            waiter.completeExceptionally(error);
        }
    }

    private ThreadFactory threadFactory(String prefix) {
        return task -> {
            Thread thread = new Thread(task, prefix + threadIds.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }

    private static Throwable unwrap(Throwable error) {
        Throwable current = error;
        while (current instanceof CompletionException && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private record Entry<V>(V value, long published) {
    }

    private final class Attempt {
        private final K key;
        private final Runnable task;
        private final List<CompletableFuture<V>> waiters = new ArrayList<>();
        private ScheduledFuture<?> timer;
        private boolean started;
        private boolean expired;
        private boolean done;

        private Attempt(K key) {
            this.key = key;
            task = () -> run(this);
        }
    }
}
