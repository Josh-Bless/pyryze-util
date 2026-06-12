package com.pyryze.util;

import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import static org.junit.jupiter.api.Assertions.*;

import reactor.core.publisher.Mono;
import reactor.core.publisher.Flux;

import java.time.Duration;

@ExtendWith(MockitoExtension.class)
public class InMemoryLockTest{
    
    
    @DisplayName("Test on InMemoryLock#acquireLock_ReleaseLock()")
    @Test
    void acquireLock_ReleaseLock(){
        
        Mono[] processes = new Mono[20];
        
        AssertSharedResource assertSharedResource = new AssertSharedResource();
        InMemoryLock inMemory = new InMemoryLock();
        
        for(int t=0; t<20; t++){
            
            String processName = "inmemory_process_"+t;
            
            processes[t] = inMemory.acquireLock(processName)
            .then(Mono.defer(() -> {
                return Mono.defer(() -> {
                    assertSharedResource.enter(processName);
                    return Mono.delay(Duration.ofMillis(100)).then();
                })
                .doOnTerminate(() -> {
                    assertSharedResource.leave(processName);
                    inMemory.releaseLock(processName)
                    .subscribe();
                });
            }));
        }
        Mono.when(processes).block();
    }
    
    @DisplayName("Test on InMemoryLock#releaseLock_IllegalMonitor()")
    @Test
    void releaseLock_IllegalMonitor(){
        
        InMemoryLock inMemoryLock = new InMemoryLock();
        
        Object rightMonitor = new Object();
        Object wrongMonitor = new Object();
        
        inMemoryLock.acquireLock(rightMonitor)
        .then(Mono.defer(() -> {
            
            assertThrows(IllegalMonitorStateException.class, () -> 
                inMemoryLock.releaseLock(wrongMonitor)
                .block()
            );
            
            assertTrue(inMemoryLock.releaseLock(rightMonitor).block());//release lock
            
            assertFalse(inMemoryLock.releaseLock(rightMonitor).block());//lock has been released already
            return Mono.empty();
        }))
        .block();
    }
}
