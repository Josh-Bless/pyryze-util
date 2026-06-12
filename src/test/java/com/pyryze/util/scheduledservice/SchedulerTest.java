package com.pyryze.util.scheduledservice;

import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import static org.junit.jupiter.api.Assertions.*;

import reactor.core.publisher.Mono;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.time.Duration;
import java.time.Instant;

@ExtendWith(MockitoExtension.class)
public class SchedulerTest{
    
    Scheduler scheduler = new Scheduler();
    
    @DisplayName("Test on Scheduler#acceptTaskEagerly_cancelAfterFirstTaskOccurence()")
    @Test
    void acceptTaskEagerly_cancelAfterFirstTaskOccurence(){
        
        int limit = 1;//cancel after the first occurence of task
        Sinks.One<Long> finishTime = Sinks.one();
        Duration period = Duration.ofMillis(10l);
        AtomicInteger taskRunTimes = new AtomicInteger(0);
        
        ScheduleRun scheduleRun = (arg,disposable) -> {
            
            if(taskRunTimes.incrementAndGet()==limit){
                disposable.dispose();
                finishTime.tryEmitValue(System.currentTimeMillis());
            }
            
            return Mono.empty();
        };
        
        Long startTime = System.currentTimeMillis();
        scheduler.acceptTaskEagerly(period,scheduleRun,null);
        
        Duration expectedTimeSpent = Duration.ofMillis(0l);
        
        Long timeDelta = finishTime.asMono()
        .map(_finishTime -> _finishTime-startTime)
        .block();
        Duration actualTimeSpent = Duration.ofMillis(timeDelta);
        
        assertEquals(taskRunTimes.get(), 1l);
        System.out.printf("\n[acceptTaskEagerly_cancelAfterFirstTaskOccurence] ActualTimeSpent-ExpectedTimeSpent Deviation => %s millisescs", (actualTimeSpent.toMillis() - expectedTimeSpent.toMillis()));
        
    }
    @DisplayName("Test on Scheduler#acceptTaskEagerly()")
    @Test
    void acceptTaskEagerly(){
        
        int limit = 3;
        Sinks.One<Long> finishTime = Sinks.one();
        Duration period = Duration.ofMillis(10l);
        AtomicInteger taskRunTimes = new AtomicInteger(0);
        
        ScheduleRun scheduleRun = (arg,disposable) -> {
            
            if(taskRunTimes.incrementAndGet()==limit){
                disposable.dispose();
                finishTime.tryEmitValue(System.currentTimeMillis());
            }
            
            return Mono.empty();
        };
        
        Long startTime = System.currentTimeMillis();
        scheduler.acceptTaskEagerly(period,scheduleRun,null);
        
        Duration expectedTimeSpent = //1
        period//2
        .plus(period);//3(limit reached)
        
        Long timeDelta = finishTime.asMono()
        .map(_finishTime -> _finishTime-startTime)
        .block();
        Duration actualTimeSpent = Duration.ofMillis(timeDelta);
        
        assertEquals(taskRunTimes.get(), 3l);
        assertTrue(actualTimeSpent.toMillis() >= expectedTimeSpent.toMillis());
        System.out.printf("\n[acceptTaskEagerly] ActualTimeSpent-ExpectedTimeSpent Deviation => %s millisescs", (actualTimeSpent.toMillis() - expectedTimeSpent.toMillis()));
        
    }
    
    @DisplayName("Test on Scheduler#acceptTask()")
    @Test
    void acceptTask(){
        
        int limit = 3;
        Sinks.One<Long> finishTime = Sinks.one();
        Duration delay = Duration.ofMillis(10l);
        Duration period = Duration.ofMillis(10l);
        AtomicInteger taskRunTimes = new AtomicInteger(0);
        
        ScheduleRun scheduleRun = (arg,disposable) -> {
            
            if(taskRunTimes.incrementAndGet()==limit){
                disposable.dispose();
                finishTime.tryEmitValue(System.currentTimeMillis());
            }
            
            return Mono.empty();
        };
        
        Long startTime = System.currentTimeMillis();
        scheduler.acceptTask(delay,period,scheduleRun,null);
        
        Duration expectedTimeSpent = delay//1
        .plus(period)//2
        .plus(period);//3(limit reached)
        
        Long timeDelta = finishTime.asMono()
        .map(_finishTime -> _finishTime-startTime)
        .block();
        Duration actualTimeSpent = Duration.ofMillis(timeDelta);
        
        assertEquals(taskRunTimes.get(), 3l);
        assertTrue(actualTimeSpent.toMillis() >= expectedTimeSpent.toMillis());
        System.out.printf("\n[acceptTask] ActualTimeSpent-ExpectedTimeSpent Deviation => %s millisescs", (actualTimeSpent.toMillis() - expectedTimeSpent.toMillis()));
    }
}
