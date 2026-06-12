package com.pyryze.util;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.concurrent.atomic.AtomicInteger;

public class AssertSharedResource{
        
    final AtomicInteger counter = new AtomicInteger(0);
    final int delta = 20;
        
    public void enter(String process){
        assertEquals(counter.addAndGet(delta), delta, String.format("Process [%s] trespasses : counter should equals delta[20]...indicating only a process accessing...",process));
    }
            
    public void leave(String process){
        assertEquals(counter.addAndGet(negative(delta)), 0, String.format("Process [%s] gets intruded : counter should equals 0...indicating no other process accessing...",process));
    }
        
    public static Integer negative(Integer num){
        return num>0 ? -num : num;
    }
}