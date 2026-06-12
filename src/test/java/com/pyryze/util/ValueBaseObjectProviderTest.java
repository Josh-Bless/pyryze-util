package com.pyryze.util;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.*;


@ExtendWith(MockitoExtension.class)
public class ValueBaseObjectProviderTest{
    
    ValueBaseObjectProvider<List<String>>valueBaseObjectProvider = new ValueBaseObjectProvider<>();
    
    /*@DisplayName("Test on ValueBaseObjectProvider#resolveWithFallBackObject()")
    @Test
    void resolveWithFallBackObject(){
        
        List<String>fallBackObject = new ArrayList<>();
        List<String>retrievedObject = valueBaseObjectProvider.getObject("objectX",()->fallBackObject);
        
        assertSame(fallBackObject,retrievedObject);
    }
    
    @DisplayName("Test on ValueBaseObjectProvider#resolveWithExistingObject()")
    @Test
    void resolveWithExistingObject(){
        
        ValueBaseObjectProvider<List<String>>valueBaseObjectProvider = new ValueBaseObjectProvider<>();
        
        List<String>existingObject = new ArrayList<>();
        valueBaseObjectProvider.getObject("objectY",()->existingObject);
        
        List<String>fallBackObject = new ArrayList<>();
        
        List<String>retrievedObject = valueBaseObjectProvider.getObject("objectY",()->fallBackObject);
        
        assertSame(existingObject,retrievedObject);
        assertNotSame(fallBackObject,retrievedObject);
    }*/
}