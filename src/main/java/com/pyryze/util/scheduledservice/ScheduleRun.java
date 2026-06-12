package com.pyryze.util.scheduledservice;

import reactor.core.publisher.Mono;
import reactor.core.Disposable;

public interface ScheduleRun{
    
    public Mono<?> runTask(Object arg, Disposable disposable);
}