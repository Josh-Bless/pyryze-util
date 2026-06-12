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
import reactor.core.scheduler.Schedulers;

import java.util.*;
import java.util.function.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.CompletableFuture;

import com.pyryze.util.ThreadSafeExecutor.ExecuteResult;

@ExtendWith(MockitoExtension.class)
public class ThreadSafeExecutorTest{
    
    int testId = 0;
    ThreadSafeExecutor threadSafeExecutor = new ThreadSafeExecutor();
    
    @DisplayName("Test on InMemoryLock#executeThreadSafely_1_failOnAnotherThreadPresent()")
    @Test
    void executeThreadSafely_1_failOnAnotherThreadPresent(){
        
        boolean failOnAnotherThreadPresent = true;
        int trialTime = 10;
        AssertSharedResource assertSharedResource = new AssertSharedResource();
        
        List<ExecuteResult<Boolean>>execResults = stimulateExecResults(action -> {
            return threadSafeExecutor.executeThreadSafely(action,failOnAnotherThreadPresent,trialTime);
        },assertSharedResource);
        
        execResults.forEach(execResult -> {
            assertEquals(execResult.triedTimes(),1,"failOnAnotherThreadPresent is true...hence all execResult#triedTimes must be equal to 1 but this#execResult#triedTimes is "+execResult.triedTimes());
        });
    }
    
    @DisplayName("Test on InMemoryLock#executeThreadSafely_1_trialTime()")
    @Test
    void executeThreadSafely_1_trialTime(){
        
        boolean failOnAnotherThreadPresent = false;
        int trialTime = 2;
        AssertSharedResource assertSharedResource = new AssertSharedResource();
        
        List<ExecuteResult<Boolean>>execResults = stimulateExecResults(action -> {
            return threadSafeExecutor.executeThreadSafely(action,failOnAnotherThreadPresent,trialTime);
        },assertSharedResource);
        
        execResults.forEach(execResult -> {
            assertTrue(execResult.triedTimes()<=2,"trialTime is 2...hence all execResult#triedTimes must not exceed 2 but this#execResult#triedTimes is "+execResult.triedTimes());
        });
    }
    
    @DisplayName("Test on InMemoryLock#executeThreadSafely_2_failOnAnotherThreadPresent()")
    @Test
    void executeThreadSafely_2_failOnAnotherThreadPresent(){
        
        boolean failOnAnotherThreadPresent = true;
        AssertSharedResource assertSharedResource = new AssertSharedResource();
        
        List<ExecuteResult<Boolean>>execResults = stimulateExecResults(action -> {
            return threadSafeExecutor.executeThreadSafely(action,failOnAnotherThreadPresent);
        },assertSharedResource);
        
        execResults.forEach(execResult -> {
            assertEquals(execResult.triedTimes(),1,"failOnAnotherThreadPresent is true...hence all execResult#triedTimes must be equal to 1 but this#execResult#triedTimes is "+execResult.triedTimes());
        });
    }
    
    @DisplayName("Test on InMemoryLock#executeThreadSafely_3()")
    @Test
    void executeThreadSafely_3(){
        
        AssertSharedResource assertSharedResource = new AssertSharedResource();
        
        List<ExecuteResult<Boolean>>execResults = stimulateExecResults(action -> {
            return threadSafeExecutor.executeThreadSafely(action);
        },assertSharedResource);
        
        execResults.forEach(execResult -> {
            assertNotNull(execResult.response(),"execResult#response must not be null");
        });
    }
    
    List<ExecuteResult<Boolean>> stimulateExecResults(
        Function<Supplier<Boolean>,ExecuteResult<Boolean>>threadSafeExecutorCall,
        AssertSharedResource assertSharedResource
    ){
        List<Mono<ExecuteResult<Boolean>>> processes = new ArrayList<>();
        for(int t=0; t<15; t++){
            
            String processName = "process_"+testId+"_"+t;
            
            Mono<ExecuteResult<Boolean>> process = Mono.fromFuture(
                CompletableFuture.supplyAsync(() -> {
                    Supplier<Boolean>action = getAction(assertSharedResource,processName);
                    return threadSafeExecutorCall.apply(action);
                })
            )
            .subscribeOn(Schedulers.boundedElastic());
            processes.add(process);
        }
        List<ExecuteResult<Boolean>>executedProccesses = new ArrayList<>();
        
        Flux.merge(processes).toIterable()
        .forEach(executedProccess -> executedProccesses.add(executedProccess));
        
        return executedProccesses;
    }
    
    Supplier<Boolean> getAction(AssertSharedResource assertSharedResource, String processName){
        testId++;
        return  () -> {
            assertSharedResource.enter(processName);
            try{
                Thread.sleep(100l);//stimulate delay
            }catch(InterruptedException e){
                throw new RuntimeException(e);
            }
            assertSharedResource.leave(processName);
            return true;
        };
        
    }
}