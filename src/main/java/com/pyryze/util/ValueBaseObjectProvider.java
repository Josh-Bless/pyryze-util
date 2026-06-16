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

import java.lang.ref.WeakReference;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.*;
import java.util.function.Supplier;
import java.time.Duration;

import com.pyryze.util.scheduledservice.Scheduler;

/**
 * ValueBaseObjectProvider provides objects — non-existing objects 
 * are created and cached lazily
 * for subsequent retrieval, while existing live objects are returned when available.
 *
 * ValueBaseObjectProvider keeps objects for the period they are being referenced,
 * thus ensuring
 * consistent object identity for shared usage while still maintaining low memory usage.
 * 
 * Keys and values are referenced via WeakReference to allow 
 * garbage collection when no longer in use.
 * Keys are Strings while values are generic.
 * 
 * NOTE: String keys are interned to ensure that the same object is 
 * provided for a particular String value regardless of different String instances.
 * This should be considered when using Strings you do not wish to be interned for 
 * any reason.
 * 
 * Not suitable for Java 6 and earlier due to potential OutOfMemoryError, 
 * since prior to Java 7, interned Strings were not properly garbage-collected.
 * 
 * @param <T> the type of value managed by this provider
 * 
 * @author Onyeche Joshua Blessing
*/
public class ValueBaseObjectProvider<T>{
    
    static {
        String version = System.getProperty("java.specification.version");
        
        double v = Double.parseDouble(version);

        if (v < 1.7) {
            throw new UnsupportedClassVersionError(
                "ValueBaseObjectProvider requires Java 7 or higher. Detected: " + version
            );
        }
    }
    
    private final static Duration CLEAN_UP_SCHEDULE = Duration.ofMinutes(10l);
    
    private final static Scheduler scheduler = new Scheduler();
    
    private final ThreadSafeExecutor threadSafeExecutor = new ThreadSafeExecutor();
    
    private final WeakHashMap<String,WeakReference<T>> cache = new WeakHashMap<>();
    
    /**
	 * Creates a new {@code ValueBaseObjectProvider} instance.
	 */
    public ValueBaseObjectProvider(){}
    
    /**
	 * Returns an object associated with the given key.
	 *
	 * <p>If an object already exists and is still strongly reachable, it is returned.
	 * Otherwise, a new object is created using the provided {@code fallBackSupplier},
	 * cached, and returned for subsequent calls.</p>
	 *
	 * <p>Note: Keys are interned internally, meaning logically equal String keys
	 * may reference the same cached object instance.</p>
	 *
	 * @param key the string key used to retrieve the object; must not be {@code null}
	 * @param fallBackSupplier supplier used to create the object if none exists; must not be {@code null}
	 * @return the cached or newly created object associated with the key
	 * @throws NullPointerException if {@code key} or {@code fallBackSupplier} is {@code null}
	 */
    public T getObject(String key, Supplier<T> fallBackSupplier){
        
        Objects.requireNonNull(key,"key cant be null");
        Objects.requireNonNull(fallBackSupplier,"fallBackSupplier cant be null");
        
        key.intern();
        threadSafeExecutor.executeThreadSafely(() -> {
            if(cache.get(key) == null || cache.get(key).get() == null){
                T fallBack = fallBackSupplier.get();
                cache.put(key,new WeakReference(fallBack));
                schedule(key);
            }
            return null;
        });
        return cache.get(key).get();
    }
    
    private void schedule(String key){
        scheduler.acceptTask(
            CLEAN_UP_SCHEDULE,
            CLEAN_UP_SCHEDULE,
            (arg,disposable)->{
                if(cache.get(key)==null){
                    disposable.dispose();
                    return Mono.empty();
                }
                if(cache.get(key).get()==null){
                    cache.remove(key);
                    disposable.dispose();
                }
                return Mono.empty();
            },
            null
        );
    }
}