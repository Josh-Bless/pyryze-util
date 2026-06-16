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

import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.*;
import java.util.*;



/**
 * Executes tasks in a thread-safe manner without blocking threads or introducing
 * a reactive pipeline. It achieves this by leveraging the CAS
 * (Compare-And-Set) mechanism.
 *
 * ThreadSafeExecutor is most useful for lightweight tasks that require
 * thread safety. Lightweight tasks in this context are memory-bound tasks
 * that do not require a reactive pipeline.
 *
 * @author Onyeche Joshua Blessing
 */
public class ThreadSafeExecutor{
    
    private final static Integer ID_LIMIT = Integer.MAX_VALUE - 1;
    
    private final static Integer PIONEER_ID = -1;
    
    private final static String FINISH_KEY = "FINISH";
    
    private final AtomicInteger idIssuer = new AtomicInteger(PIONEER_ID); 
    
    private final AtomicReference<State> atomicReference = new AtomicReference(new State(PIONEER_ID));
    
    private final Map<String,Integer>finished = new HashMap<>(){{
        put(FINISH_KEY,PIONEER_ID);
    }};
    
    /**
	 * Creates a new {@code ThreadSafeExecutor} instance.
	 */
    public ThreadSafeExecutor(){}
    
    private <T> ExecuteResult<T> executeThreadSafely(Supplier<T> action,Boolean failOnAnotherThreadPresent,Integer trialTime){
        
        failOnAnotherThreadPresent = failOnAnotherThreadPresent == null ? false : failOnAnotherThreadPresent;
        
        idIssuer.compareAndSet(ID_LIMIT,PIONEER_ID);
        State incoming = new State(idIssuer.incrementAndGet());
        int times = 0;
        while(true){
            times++;
            State current = atomicReference.get();
            Integer currentId = current.id();
            if(finished.get(FINISH_KEY) != currentId){
                if(failOnAnotherThreadPresent || (trialTime!=null&&trialTime>=times) ){
                    return new ExecuteResult<T>(null,times);
                }
                continue;
            }
            if(atomicReference.compareAndSet(current,incoming)){
                T t = null;
                try{
                    t = action.get();
                }finally{
                    finished.put(FINISH_KEY,incoming.id());
                }
                return new ExecuteResult<T>(t,times);
            }
            else{
                if(failOnAnotherThreadPresent || (trialTime!=null&&trialTime>=times) ){
                    return new ExecuteResult<T>(null,times);
                }
            }
        }
    }
    
    /**
	 * Executes the given action in a thread-safe manner.
	 *
	 * @param action the task to execute; must not be {@code null}
	 * @param failOnAnotherThreadPresent if {@code true}, execution fails immediately
	 *                                   when another thread is already executing;
	 *                                   otherwise retries until successful or trial
	 *                                   limit is reached
	 * @param trialTime the maximum number of attempts for retrial
	 * @param <T> the result type
	 * @return an {@code ExecuteResult} containing the action response and
	 *         the number of attempts made
	 */
    public <T> ExecuteResult<T> executeThreadSafely(Supplier<T> action,boolean failOnAnotherThreadPresent,int trialTime){
        return executeThreadSafely(
            action,
            Boolean.valueOf(failOnAnotherThreadPresent),
            Integer.valueOf(trialTime)
        );
    }
    
    /**
	 * Executes the given action in a thread-safe manner with
	 * {@code Integer trialTime} set to {@code null} internally
	 * 
	 * @param action the task to execute; must not be {@code null}
	 * @param failOnAnotherThreadPresent if {@code true}, execution fails immediately
	 *                                   when another thread is already executing
	 * @param <T> the result type
	 * @return an {@code ExecuteResult} containing the action response and
	 *         the number of attempts made
	 */
    public <T> ExecuteResult<T> executeThreadSafely(Supplier<T> action,boolean failOnAnotherThreadPresent){
        return executeThreadSafely(action,failOnAnotherThreadPresent,null);
    }
    
    /**
	 * Executes the given action in a thread-safe manner with
	 * {@code Integer trialTime} and {@code Boolean failOnAnotherThreadPresent} set to {@code null} internally
	 *
	 * @param action the task to execute; must not be {@code null}
	 * @param <T> the result type
	 * @return an {@code ExecuteResult} containing the action response and
	 *         the number of attempts made
	 */
    public <T> ExecuteResult<T> executeThreadSafely(Supplier<T> action){
        return executeThreadSafely(action,null,null);
    }
    
    /**
	 * Represents the result of a thread-safe execution.
	 *
	 * @param response the response returned by the executed action. the response would be {@code null} if {@code Supplier<T> action} did not get called
	 * @param triedTimes the number of attempts made before completion
	 * @param <T> the response type
	 */
    public static record ExecuteResult<T>(T response, int triedTimes){}
    
    record State(Integer id){}
}