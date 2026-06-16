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
 
package com.pyryze.util.scheduledservice;

import reactor.core.publisher.Mono;
import reactor.core.publisher.Flux;
import reactor.core.Disposable;
import reactor.core.publisher.Sinks;

import java.util.concurrent.*;
import java.time.Duration;

/**
 * Runs scheduled tasks reactively.
 *
 * This scheduler provides eager and delayed scheduling strategies using Reactor.
 * It supports passing a Disposable handle to allow tasks to control or cancel
 * their own execution lifecycle.
 * 
 * @author Onyeche Joshua Blessing
 */
public class Scheduler{
    
    /**
	 * Creates a new {@code Scheduler} instance.
	 */
    public Scheduler(){}
    
    /**
     * Runs the task immediately upon subscription, then continues execution
     * periodically based on the provided interval period.
     *
     * <p>The task is executed eagerly before the first interval tick.</p>
     *
     * <p>The returned subscription is made available to the task via a {@link Disposable}
     * so that it can be cancelled or inspected if needed.</p>
     *
     * @param period the interval between subsequent task executions
     * @param scheduleRun the task handler responsible for execution logic
     * @param scheduleRunArg argument passed to each task execution
     */
    public void acceptTaskEagerly(
        Duration period,
        ScheduleRun scheduleRun,
        final Object scheduleRunArg
    ){
        
        Sinks.One<Disposable> sink = Sinks.one();
        
        Disposable disposable = Flux.just(0)
        .flatMap(emittedValue -> sink.asMono())
        .flatMap(_disposable -> {
            return scheduleRun.runTask(scheduleRunArg,_disposable)
            .thenMany(Flux.interval(period,period))
            .flatMap(emitedValue -> scheduleRun.runTask(scheduleRunArg,_disposable));
        })
        .subscribe();
        
        sink.tryEmitValue(disposable);
    }
    
    /**
     * Runs the task after an initial delay, then continues execution periodically
     * based on the provided period.
     *
     * <p>The first execution occurs after {@code delay}, followed by repeated execution
     * every {@code period} duration.</p>
     *
     * <p>The task receives a {@link Disposable} instance representing the active
     * subscription, allowing cancellation or lifecycle awareness.</p>
     *
     * @param delay the initial delay before the first execution
     * @param period the interval between subsequent executions
     * @param scheduleRun the task handler responsible for execution logic
     * @param scheduleRunArg argument passed to each task execution
     */
    public void acceptTask(
        Duration delay, 
        Duration period,
        ScheduleRun scheduleRun,
        final Object scheduleRunArg
    ){
        
        Sinks.One<Disposable> sink = Sinks.one();
        DisposableWrapper disposableWrap = new DisposableWrapper();
        
        Disposable disposable = Flux.interval(delay,period)
        .flatMap(emitedValue -> {
            return Mono.justOrEmpty(disposableWrap.getDisposable())
            .switchIfEmpty(Mono.defer(()->{
                return sink.asMono()
                .doOnNext(disposableWrap::setDisposable);
            }))
            .flatMap(_disposable -> scheduleRun.runTask(scheduleRunArg,_disposable));
        })
        .subscribe();
        
        sink.tryEmitValue(disposable);
    }
    
    class DisposableWrapper{
    
        public Disposable disposable;
    
        public Disposable getDisposable(){
            return disposable;
        }
    
        public void setDisposable(Disposable disposable){
            this.disposable = disposable;
        }
    }
}