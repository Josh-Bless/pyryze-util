package com.pyryze.util;

import reactor.core.publisher.Mono;

import java.lang.ref.WeakReference;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.*;
import java.util.function.Supplier;
import java.time.Duration;

import com.pyryze.util.scheduledservice.Scheduler;

/*
    ValueBaseObjectProvider provides objects — unexisting object are created and cached timely for subsesequent object retrieval while existing live objects are retrieved
    ValueBaseObjectProvider keeps objects for the period it is being referenced to, thus ensuring same reference to objects intended to be shared while still maintaining low memory usage. 
    Keys and Values are referenced by a WeakReference
    Its Keys are String while Value is generic
    NOTE : String keys are interned to ensure a same Object is provided for a particular String value regardless of String keys memory difference. Hence this should be considered when using Strings you dont wish to be interned for whatsoever reason as key
    Not suitable for Java 6 and earlier due to possible OutOfMemoryError since prior to Java 7, interned objects are not reachable by the garabage collector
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
    
    public T getObject(String key, Supplier<T> fallBackSupplier){
        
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