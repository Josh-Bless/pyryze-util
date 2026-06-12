package com.pyryze.util.scheduledservice;

import reactor.core.publisher.Mono;
import reactor.core.publisher.Flux;
import reactor.core.Disposable;
import reactor.core.publisher.Sinks;

import java.util.concurrent.*;
import java.time.Duration;

/*
* Runs scheduled tasks reactively
*/
public class Scheduler{
    
    /*
        Runs task instantly, after which subsequent running of task occurs after @param period Duration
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
    
    /*
        Runs task initially after @param delay Duration, after which subsequent running of task occurs after @param period Duration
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