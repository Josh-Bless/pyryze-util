package com.pyryze.util;

import reactor.core.publisher.Mono;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/*
* Reactively provides lock to contexts within application
*/
public class InMemoryLock {
    private final AtomicReference<Sinks.One<Void>> lockReference;
    private final AtomicBoolean isLocked = new AtomicBoolean(false);
    private Object lockHolder = null;
    
    public InMemoryLock(){
        Sinks.One<Void> lockHoldSink = Sinks.one();
        lockHoldSink.tryEmitEmpty();
        lockReference = new AtomicReference(lockHoldSink);
    }
    
    public Mono<Void> acquireLock(Object monitor) {
        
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
    
    /*calling on this method with an object monitor that is not currently holding the lock would result to IllegalMonitorStateException
    * returns true if calling releaseLock had an effect otherwise returns false
    */
    public Mono<Boolean> releaseLock(Object monitor) {
        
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