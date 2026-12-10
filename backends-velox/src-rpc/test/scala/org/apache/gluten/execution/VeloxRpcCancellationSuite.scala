/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.gluten.execution

import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd, SparkListenerTaskStart}
import org.apache.spark.sql.Row

import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}

/**
 * A killed task stops waiting for its outstanding RPC calls. `demo_slow_rpc` answers after 30 s; a
 * cancelled job's task must end, and free its slot, long before that.
 */
class VeloxRpcCancellationSuite extends VeloxRpcSuiteBase {

  test("cancelling a job frees the task's slot while its RPC calls are outstanding") {
    val started = new CountDownLatch(1)
    val running = new AtomicInteger()
    val lastEndedAt = new AtomicLong()
    val listener = new SparkListener {
      override def onTaskStart(e: SparkListenerTaskStart): Unit = {
        running.incrementAndGet()
        started.countDown()
      }
      override def onTaskEnd(e: SparkListenerTaskEnd): Unit = {
        lastEndedAt.set(System.nanoTime())
        running.decrementAndGet()
      }
    }
    spark.sparkContext.addSparkListener(listener)
    try {
      @volatile var failure: Throwable = null
      val query = new Thread(
        () => {
          spark.sparkContext.setJobGroup("slow", "slow rpc", interruptOnCancel = true)
          try {
            spark.sql("SELECT demo_slow_rpc(a) FROM t").collect()
          } catch {
            case t: Throwable => failure = t
          }
        })
      query.start()
      assert(started.await(60, TimeUnit.SECONDS))
      Thread.sleep(2000)
      val cancelledAt = System.nanoTime()
      spark.sparkContext.cancelJobGroup("slow")
      query.join(60000)
      assert(failure != null && failure.getMessage.contains("cancelled"), failure)
      val deadline = cancelledAt + TimeUnit.SECONDS.toNanos(20)
      while (running.get > 0 && System.nanoTime() < deadline) Thread.sleep(50)
      assert(running.get == 0, "a task was still running 20 s after the cancel")
      val busyMs = TimeUnit.NANOSECONDS.toMillis(lastEndedAt.get - cancelledAt)
      assert(busyMs < 10000, s"a task slot stayed busy $busyMs ms after the cancel")
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
    // The executor still runs RPC queries.
    checkRpc(
      "SELECT k, demo_rpc(a) FROM t",
      (0 until 8).map(i => Row(i, demo(s"a$i"))),
      numCalls = 1)
  }
}
