/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.beam.sdk.io.astra.db.utils;

/*-
 * #%L
 * Beam SDK for Astra
 * --
 * Copyright (C) 2023 DataStax
 * --
 * Licensed under the Apache License, Version 2.0
 * You may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * 
 *   http://www.apache.org/licenses/LICENSE-2.0
 * 
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 * #L%
 */

import java.io.Serializable;

/**
 * Interface for rate limiting operations in AstraDB IO.
 * 
 * <p>Implementations of this interface control the rate at which operations
 * (reads or writes) are performed against the Astra database. This is useful
 * for preventing overload and staying within rate limits.
 * 
 * <p>Implementations must be {@link Serializable} as they will be distributed
 * across workers in a Beam pipeline.
 * 
 * <p>Note: Due to the Beam programming model, rate limiting is applied per DoFn
 * instance. Users should estimate and configure limits accordingly based on their
 * expected parallelism.
 */
public interface RateLimiter extends Serializable {
  
  /**
   * Attempts to acquire a permit to perform an operation.
   * 
   * <p>This method will block until a permit is available or the thread is interrupted.
   * 
   * @throws InterruptedException if the thread is interrupted while waiting
   */
  void acquire() throws InterruptedException;
  
  /**
   * Attempts to acquire multiple permits to perform operations.
   * 
   * <p>This method will block until the requested number of permits are available
   * or the thread is interrupted.
   * 
   * @param permits the number of permits to acquire
   * @throws InterruptedException if the thread is interrupted while waiting
   * @throws IllegalArgumentException if permits is negative or zero
   */
  void acquire(int permits) throws InterruptedException;
  
  /**
   * Returns the configured rate limit in operations per second.
   * 
   * @return the rate limit in operations per second
   */
  double getRate();
}
