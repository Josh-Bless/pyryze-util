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
import reactor.core.Disposable;

/**
 * Represents a reactive task that can be scheduled and executed by {@link Scheduler}.
 *
 * <p>The task receives:
 * <ul>
 *   <li>{@code arg} - user-provided execution argument</li>
 *   <li>{@code disposable} - handle to the running subscription</li>
 * </ul>
 * 
 * @author Onyeche Joshua Blessing
 */
public interface ScheduleRun{
    
    /**
     * Executes the scheduled task.
     *
     * @param arg user-provided argument passed from the scheduler
     * @param disposable the active subscription controlling execution lifecycle
     * @return a {@link reactor.core.publisher.Mono} signaling completion of the task
     */
    public Mono<?> runTask(Object arg, Disposable disposable);
}