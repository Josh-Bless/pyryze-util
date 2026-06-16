/*
 * Copyright 2002-present the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
 
 package com.pyryze.util;

import reactor.core.publisher.Mono;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Reactively provides locking for contexts within the application.
 *
 * @author Onyeche Joshua Blessing
 */
public class InMemoryLock {
    private final AtomicReference<Sinks.One<Void>> lockReference;
    private final AtomicBoolean isLocked = new AtomicBoolean(false);
    private Object lockHolder = null;
    
    /**
	 * Creates a new {@code InMemoryLock} instance.
	 */
    public InMemoryLock(){
        Sinks.One<Void> lockHoldSink = Sinks.one();
        lockHoldSink.tryEmitEmpty();
        lockReference = new AtomicReference(lockHoldSink);
    }
    
    /**
     * Acquires an exclusive lock on the given monitor and returns a reactive signal
     * that completes when the lock has been successfully acquired.
     * <p>
     * The returned {@link reactor.core.publisher.Mono} completes without emitting
     * a value once the caller has obtained the lock. This method is intended for
     * reactive workflows where lock acquisition must be coordinated without
     * blocking the calling thread.
     *
     * @param monitor the monitor object used as the lock target; must not be {@code null}
     * @return a {@link reactor.core.publisher.Mono} that completes when the lock is acquired
     * @throws NullPointerException if {@code monitor} is {@code null}
    */
    public Mono<Void> acquireLock(Object monitor) {
        
        Objects.requireNonNull(monitor,"monitor cant be null");
        boolean expect = false;
        boolean update = true;
        
        if (isLocked.compareAndSet(expect, update)) {
            lockHolder = monitor;
            lockReference.set(Sinks.one());//populate lockReference with its sink that subsequent subscribers would subscribe to
            return Mono.empty();
        }
        else{
            return lockReference.get().asMono()
            .then(Mono.defer(() -> acquireLock(monitor))); // Wait for lock release then recurse to setUp isLocked with update#false
        }
    }
    
    /**
     * Releases the lock associated with the given monitor.
     * <p>
     * If the specified monitor is not currently holding a lock, invoking this
     * method results in an {@link IllegalMonitorStateException}.
     * </p>
     * <p>
     * The returned {@link reactor.core.publisher.Mono} emits:
     * <ul>
     *   <li>{@code true} if the lock was successfully released and the call had an effect</li>
     *   <li>{@code false} if the lock release operation had no effect</li>
     * </ul>
     *
     * @param monitor the monitor object whose associated lock should be released;
     *                must not be {@code null}
     * @return a {@link reactor.core.publisher.Mono} emitting whether the release operation had an effect
     * @throws IllegalMonitorStateException if the monitor is not currently holding a lock or if the monitor is {@code null}
    */
    public Mono<Boolean> releaseLock(Object monitor) {
        
        Objects.requireNonNull(monitor,"monitor cant be null");
        if(monitor != null && monitor == lockHolder){
            
            boolean expect = true;
            boolean update = false;
            Sinks.One<Void> lockHoldSink = lockReference.get();
            
            if (isLocked.compareAndSet(expect, update)) {
                lockHoldSink.tryEmitEmpty(); // Signal waiting subscribers so they go another round of try to acquire the lock
                return Mono.just(true);
            }
            return Mono.just(false);
        }
        return Mono.error(new IllegalMonitorStateException());
    }
}