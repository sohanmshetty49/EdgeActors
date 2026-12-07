package com.northeastern.cs5010.actors;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Everything the system keeps for one live actor: its current instance, its
 * mailbox, its place in the supervision tree, and its restart budget.
 *
 * <p>The mailbox and ref survive restarts; only the instance is replaced. That
 * is why messages queued behind a failing message are still processed by the
 * fresh instance.
 *
 * <p>Locking rule: the instance is only touched while holding this cell's
 * {@link #lock}, and no code ever holds two cells' locks at once. Supervision
 * decisions run after the failing receive has returned and released its
 * lock, so escalations from many children at the same time cannot deadlock.
 *
 * <p>The lock is a {@link ReentrantLock}, not {@code synchronized}: on Java
 * 21 a virtual thread that blocks inside a {@code synchronized} block is
 * pinned to its OS carrier thread, so actors that block inside receive (a
 * sleep, I/O, waiting for a reply) could only run as many at once as there
 * are CPU cores. Blocking while holding a ReentrantLock parks the virtual
 * thread and frees its carrier.
 */
final class ActorCell {

    final ActorRef ref;
    final Class<? extends Actor> type;
    final ActorCell parent;
    final Supervision supervision;
    final RestartBudget budget;
    final Mailbox mailbox = new Mailbox();
    final Set<ActorCell> children = ConcurrentHashMap.newKeySet();
    final AtomicLong failures = new AtomicLong();
    final AtomicLong restarts = new AtomicLong();
    final AtomicLong processed = new AtomicLong();
    final AtomicLong processingNanos = new AtomicLong();

    volatile boolean stopped;
    volatile boolean started;
    volatile Throwable lastFailure;
    volatile Thread thread;

    private Actor instance;

    /** Guards the instance: receive, preStart, postStop and instance swaps. */
    final ReentrantLock lock = new ReentrantLock();

    ActorCell(ActorRef ref, Class<? extends Actor> type, ActorCell parent, Supervision supervision,
              RestartBudget budget) {
        this.ref = ref;
        this.type = type;
        this.parent = parent;
        this.supervision = supervision;
        this.budget = budget;
    }

    /** Makes the given instance current. Caller holds this cell's lock or owns the cell exclusively. */
    void install(Actor fresh, ActorSystem system) {
        fresh.setSelf(ref);
        fresh.attach(system);
        instance = fresh;
    }

    Actor instance() {
        return instance;
    }

    /** Runs preStart on the current instance; returns the failure, if any. */
    RuntimeException start() {
        lock.lock();
        try {
            started = true;
            instance.preStart();
            return null;
        } catch (RuntimeException e) {
            return e;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Delivers one message; returns the failure, if any, after releasing the
     * lock. A message already taken from the mailbox is always processed, even
     * if a stop arrives at the same moment, so it is never dropped uncounted.
     */
    RuntimeException process(Message message) {
        lock.lock();
        long start = System.nanoTime();
        try {
            instance.receive(message);
            return null;
        } catch (RuntimeException e) {
            return e;
        } finally {
            // Failed messages count too: they used the actor's time.
            processingNanos.addAndGet(System.nanoTime() - start);
            processed.incrementAndGet();
            lock.unlock();
        }
    }

    /**
     * Runs postStop on the final instance. Called by the actor's own runner
     * thread as it exits, so stopping another actor never takes its lock.
     */
    void finish() {
        lock.lock();
        try {
            if (!started) {
                return;
            }
            instance.postStop();
        } catch (RuntimeException e) {
            System.getLogger(ActorCell.class.getName())
                .log(System.Logger.Level.WARNING, "postStop failed in " + ref.getPath(), e);
        } finally {
            lock.unlock();
        }
    }

    /** Wakes the runner thread so it notices the cell has stopped. */
    void wakeRunner() {
        Thread t = thread;
        if (t != null && t != Thread.currentThread()) {
            t.interrupt();
        }
    }
}
