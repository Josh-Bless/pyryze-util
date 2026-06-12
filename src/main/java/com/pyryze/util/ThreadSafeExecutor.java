package com.pyryze.util;

import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.*;
import java.util.*;



/*
* Executes task threadsafely without blocking thread or introducing reactive pipeline. It does achieve this by leveraging the CAS mechanism
* ThreadSafeExecutor is most likely useful in lightweight tasks that needs threadsafety. Lightweight task in the sense that such task is memory bound and hence dont need reactive pipeline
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
    
    public <T> ExecuteResult<T> executeThreadSafely(Supplier<T> action,boolean failOnAnotherThreadPresent,int trialTime){
        return executeThreadSafely(
            action,
            Boolean.valueOf(failOnAnotherThreadPresent),
            Integer.valueOf(trialTime)
        );
    }
    
    public <T> ExecuteResult<T> executeThreadSafely(Supplier<T> action,boolean failOnAnotherThreadPresent){
        return executeThreadSafely(action,failOnAnotherThreadPresent,null);
    }
    
    public <T> ExecuteResult<T> executeThreadSafely(Supplier<T> action){
        return executeThreadSafely(action,null,null);
    }
    
    record State(Integer id){}
    
    public static record ExecuteResult<T>(T response, int triedTimes){}
}