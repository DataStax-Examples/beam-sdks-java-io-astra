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

import java.util.concurrent.TimeUnit;

/**
 * A simple token bucket rate limiter implementation.
 * 
 * <p>This rate limiter uses a token bucket algorithm to control the rate of operations.
 * Tokens are added to the bucket at a constant rate, and operations consume tokens.
 * If no tokens are available, the operation blocks until tokens become available.
 * 
 * <p>This implementation is thread-safe and suitable for use in distributed Beam pipelines.
 * 
 * <p>Example usage:
 * <pre>{@code
 * // Limit to 4096 operations per second
 * RateLimiter rateLimiter = SimpleRateLimiter.create(4096.0);
 * 
 * // Use in AstraDbIO
 * AstraDbIO.<MyEntity>read()
 *     .withToken(token)
 *     .withKeyspace(keyspace)
 *     .withTable(table)
 *     .withRateLimiter(rateLimiter)
 *     // ... other configuration
 * }</pre>
 */
public class SimpleRateLimiter implements RateLimiter {
  
  private static final long serialVersionUID = 1L;
  
  /** The rate in permits per second. */
  private final double permitsPerSecond;
  
  /** The interval between permits in nanoseconds. */
  private final long intervalNanos;
  
  /** The maximum number of stored permits (burst capacity). */
  private final double maxPermits;
  
  /** Current number of stored permits. */
  private transient double storedPermits;
  
  /** The last time permits were added. */
  private transient long nextFreeTicketNanos;
  
  /**
   * Creates a new rate limiter with the specified rate.
   * 
   * @param permitsPerSecond the rate in permits per second
   * @return a new rate limiter
   * @throws IllegalArgumentException if permitsPerSecond is not positive
   */
  public static SimpleRateLimiter create(double permitsPerSecond) {
    if (permitsPerSecond <= 0.0) {
      throw new IllegalArgumentException("Rate must be positive");
    }
    return new SimpleRateLimiter(permitsPerSecond);
  }
  
  /**
   * Private constructor.
   * 
   * @param permitsPerSecond the rate in permits per second
   */
  private SimpleRateLimiter(double permitsPerSecond) {
    this.permitsPerSecond = permitsPerSecond;
    this.intervalNanos = (long) (TimeUnit.SECONDS.toNanos(1) / permitsPerSecond);
    this.maxPermits = permitsPerSecond; // Allow burst of 1 second worth of permits
    this.storedPermits = 0.0;
    this.nextFreeTicketNanos = System.nanoTime();
  }
  
  @Override
  public synchronized void acquire() throws InterruptedException {
    acquire(1);
  }
  
  @Override
  public synchronized void acquire(int permits) throws InterruptedException {
    if (permits <= 0) {
      throw new IllegalArgumentException("Permits must be positive");
    }
    
    long nowNanos = System.nanoTime();
    
    // Add any permits that have accumulated since last call
    if (nowNanos > nextFreeTicketNanos) {
      double newPermits = (nowNanos - nextFreeTicketNanos) / (double) intervalNanos;
      storedPermits = Math.min(maxPermits, storedPermits + newPermits);
      nextFreeTicketNanos = nowNanos;
    }
    
    // Calculate wait time
    long waitNanos = 0;
    if (storedPermits < permits) {
      // Not enough stored permits, need to wait
      double permitsToWaitFor = permits - storedPermits;
      waitNanos = (long) (permitsToWaitFor * intervalNanos);
      storedPermits = 0.0;
      nextFreeTicketNanos = nowNanos + waitNanos;
    } else {
      // Enough stored permits
      storedPermits -= permits;
    }
    
    // Wait if necessary
    if (waitNanos > 0) {
      long waitMillis = TimeUnit.NANOSECONDS.toMillis(waitNanos);
      int waitNanosRemainder = (int) (waitNanos - TimeUnit.MILLISECONDS.toNanos(waitMillis));
      if (waitMillis > 0 || waitNanosRemainder > 0) {
        Thread.sleep(waitMillis, waitNanosRemainder);
      }
    }
  }
  
  @Override
  public double getRate() {
    return permitsPerSecond;
  }
  
  /**
   * Reinitialize transient fields after deserialization.
   * 
   * @return this instance
   */
  private Object readResolve() {
    this.storedPermits = 0.0;
    this.nextFreeTicketNanos = System.nanoTime();
    return this;
  }
}
