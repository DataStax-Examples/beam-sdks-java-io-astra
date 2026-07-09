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
package org.apache.beam.sdk.io.astra.db.options;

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

import org.apache.beam.sdk.io.astra.db.utils.RateLimiter;
import org.apache.beam.sdk.io.astra.db.utils.SimpleRateLimiter;
import org.junit.Test;

import static org.junit.Assert.*;

/**
 * Test class for {@link SimpleRateLimiter}.
 */
public class SimpleRateLimiterTest {

  @Test
  public void testCreate() {
    RateLimiter limiter = SimpleRateLimiter.create(100.0);
    assertNotNull(limiter);
    assertEquals(100.0, limiter.getRate(), 0.001);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testCreateWithZeroRate() {
    SimpleRateLimiter.create(0.0);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testCreateWithNegativeRate() {
    SimpleRateLimiter.create(-10.0);
  }

  @Test
  public void testAcquireSinglePermit() throws InterruptedException {
    RateLimiter limiter = SimpleRateLimiter.create(1000.0); // 1000 permits per second
    
    long startTime = System.nanoTime();
    limiter.acquire();
    long endTime = System.nanoTime();
    
    // First acquire should be nearly instant (within 10ms)
    long elapsedMillis = (endTime - startTime) / 1_000_000;
    assertTrue("First acquire should be fast", elapsedMillis < 10);
  }

  @Test
  public void testAcquireMultiplePermits() throws InterruptedException {
    RateLimiter limiter = SimpleRateLimiter.create(1000.0); // 1000 permits per second
    
    long startTime = System.nanoTime();
    limiter.acquire(5);
    long endTime = System.nanoTime();
    
    // First acquire should be nearly instant
    long elapsedMillis = (endTime - startTime) / 1_000_000;
    assertTrue("First acquire should be fast", elapsedMillis < 10);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testAcquireZeroPermits() throws InterruptedException {
    RateLimiter limiter = SimpleRateLimiter.create(100.0);
    limiter.acquire(0);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testAcquireNegativePermits() throws InterruptedException {
    RateLimiter limiter = SimpleRateLimiter.create(100.0);
    limiter.acquire(-5);
  }

  @Test
  public void testRateLimiting() throws InterruptedException {
    // Create a limiter that allows 10 operations per second
    RateLimiter limiter = SimpleRateLimiter.create(10.0);
    
    long startTime = System.currentTimeMillis();
    
    // Acquire 20 permits (should take ~2 seconds at 10 permits/sec)
    for (int i = 0; i < 20; i++) {
      limiter.acquire();
    }
    
    long endTime = System.currentTimeMillis();
    long elapsedMillis = endTime - startTime;
    
    // Should take at least 1.5 seconds (allowing some margin)
    // but less than 3 seconds (with generous margin for CI environments)
    assertTrue("Rate limiting should enforce delay: " + elapsedMillis + "ms", 
               elapsedMillis >= 1500 && elapsedMillis < 3000);
  }

  @Test
  public void testBurstCapacity() throws InterruptedException {
    // Create a limiter with low rate
    RateLimiter limiter = SimpleRateLimiter.create(10.0);
    
    // Wait to accumulate some permits
    Thread.sleep(500);
    
    // Should be able to acquire several permits quickly due to burst capacity
    long startTime = System.currentTimeMillis();
    for (int i = 0; i < 5; i++) {
      limiter.acquire();
    }
    long endTime = System.currentTimeMillis();
    
    // These should be fast due to accumulated permits
    long elapsedMillis = endTime - startTime;
    assertTrue("Burst should be fast: " + elapsedMillis + "ms", elapsedMillis < 100);
  }

  @Test
  public void testSerializability() {
    RateLimiter limiter = SimpleRateLimiter.create(100.0);
    
    // Verify it implements Serializable
    assertTrue("RateLimiter should be Serializable", 
               limiter instanceof java.io.Serializable);
  }

  @Test
  public void testConcurrentAccess() throws InterruptedException {
    final RateLimiter limiter = SimpleRateLimiter.create(100.0);
    final int numThreads = 5;
    final int permitsPerThread = 10;
    
    Thread[] threads = new Thread[numThreads];
    final long[] threadTimes = new long[numThreads];
    
    long startTime = System.currentTimeMillis();
    
    for (int i = 0; i < numThreads; i++) {
      final int threadIndex = i;
      threads[i] = new Thread(() -> {
        try {
          long threadStart = System.currentTimeMillis();
          for (int j = 0; j < permitsPerThread; j++) {
            limiter.acquire();
          }
          threadTimes[threadIndex] = System.currentTimeMillis() - threadStart;
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      });
      threads[i].start();
    }
    
    for (Thread thread : threads) {
      thread.join();
    }
    
    long totalTime = System.currentTimeMillis() - startTime;
    
    // Total permits = numThreads * permitsPerThread = 50
    // At 100 permits/sec, should take ~0.5 seconds minimum
    assertTrue("Concurrent access should be rate limited: " + totalTime + "ms", 
               totalTime >= 400);
  }
}
