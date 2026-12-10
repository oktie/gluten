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

import org.apache.spark.sql.Row

/**
 * End-to-end tests of RPC calls in the conditions of outer, semi and anti joins and of correlated
 * predicate subqueries, with Velox's demo RPC function. Each query's result is checked against the
 * same query with `demo_rpc(x)` replaced by the built-in `concat('demo: ', x)`, which returns the
 * same value.
 */
class VeloxRpcJoinSuite extends VeloxRpcSuiteBase {
  override protected def beforeAll(): Unit = {
    super.beforeAll()
    // Duplicate rows and NULLs on both sides; keys 1 and 2 have rows on both sides.
    spark
      .sql(
        "SELECT * FROM VALUES (1, 'p'), (1, 'p'), (2, 'q'), (3, 'r'), (NULL, 's'), (4, NULL) " +
          "AS l(k, x)")
      .createOrReplaceTempView("l")
    spark
      .sql(
        "SELECT * FROM VALUES (1, 'p'), (1, 'z'), (2, 'q'), (2, 'q'), (5, 'r'), (NULL, 's') " +
          "AS r(k, y)")
      .createOrReplaceTempView("r")
    spark.sql("SELECT * FROM r WHERE k > 100").createOrReplaceTempView("empty_r")
  }

  /** The same query with every `demo_rpc(` as the built-in that returns the same value. */
  private def reference(sql: String): Seq[Row] =
    spark.sql(sql.replace("demo_rpc(", "concat('demo: ', ")).collect().toSeq

  /** Checks `sql` against its reference, with at least one RPC operator, and returns it. */
  private def checkJoin(sql: String, minCalls: Int = 1): Seq[Row] = {
    val expected = reference(sql)
    val df = spark.sql(sql)
    checkAnswer(df, expected)
    assert(rpcNodes(df).size >= minCalls, df.queryExecution.executedPlan)
    assert(!plans(df).exists(_.isInstanceOf[RPCEvalExec]))
    expected
  }

  // A condition that matches some pairs: the left value equals the right one.
  private val same = "demo_rpc(l.x) = demo_rpc(r.y)"

  test("LEFT JOIN ON an RPC condition") {
    val rows = checkJoin(s"SELECT l.k, l.x, r.k, r.y FROM l LEFT JOIN r ON $same")
    // p×2 matches p, q matches q×2, r matches r; s matches s; NULL x pads.
    assert(rows.size == 2 + 2 + 1 + 1 + 1)
  }

  test("LEFT JOIN ON an equi-condition AND an RPC condition") {
    checkJoin(s"SELECT l.k, l.x, r.y FROM l LEFT JOIN r ON l.k = r.k AND $same")
  }

  test("LEFT JOIN with an RPC condition on one side only") {
    checkJoin("SELECT l.k, r.y FROM l LEFT JOIN r ON l.k = r.k AND demo_rpc(r.y) = 'demo: q'")
    checkJoin("SELECT l.k, r.y FROM l LEFT JOIN r ON demo_rpc(l.x) = 'demo: p'")
  }

  test("RIGHT JOIN and FULL JOIN ON an RPC condition") {
    checkJoin(s"SELECT l.k, l.x, r.k, r.y FROM l RIGHT JOIN r ON $same")
    checkJoin(s"SELECT l.k, l.x, r.k, r.y FROM l FULL JOIN r ON $same")
    checkJoin(s"SELECT l.k, l.x, r.k, r.y FROM l FULL JOIN r ON l.k = r.k AND $same")
  }

  test("LEFT SEMI and LEFT ANTI JOIN ON an RPC condition") {
    checkJoin(s"SELECT * FROM l LEFT SEMI JOIN r ON $same")
    checkJoin(s"SELECT * FROM l LEFT ANTI JOIN r ON $same")
    checkJoin(s"SELECT * FROM l LEFT SEMI JOIN r ON l.k = r.k AND $same")
    checkJoin(s"SELECT * FROM l LEFT ANTI JOIN r ON l.k = r.k AND $same")
  }

  test("semi and anti joins against an empty side") {
    assert(checkJoin(
      "SELECT * FROM l LEFT SEMI JOIN empty_r r ON demo_rpc(l.x) = 'demo: p'",
      0).isEmpty)
    assert(checkJoin(
      "SELECT * FROM l LEFT ANTI JOIN empty_r r ON demo_rpc(l.x) = 'demo: p'",
      0).size == 6)
  }

  test("each distinct pair of values is sent once") {
    // 5 distinct non-NULL x (with NULL) × 5 distinct y: the call sees each value pair once, not
    // each of the 6 × 6 row pairs.
    val df =
      spark.sql(s"SELECT * FROM l LEFT SEMI JOIN r ON demo_rpc(concat(l.x, r.y)) = 'demo: pp'")
    checkAnswer(df, Seq(Row(1, "p"), Row(1, "p")))
    val rows =
      plans(df).collect { case n: RPCEvalExecTransformer => n.metrics("numOutputRows").value }
    assert(rows.sum == 5 * 5, df.queryExecution.executedPlan)
  }

  test("correlated EXISTS, NOT EXISTS and IN with an RPC condition") {
    checkJoin(s"SELECT * FROM l WHERE EXISTS (SELECT 1 FROM r WHERE $same)")
    checkJoin(s"SELECT * FROM l WHERE NOT EXISTS (SELECT 1 FROM r WHERE $same)")
    checkJoin(s"SELECT * FROM l WHERE k IN (SELECT k FROM r WHERE $same)")
    checkJoin(
      s"SELECT * FROM l WHERE l.k > 1 AND EXISTS (SELECT 1 FROM r WHERE r.k = l.k AND $same)")
  }

  test("EXISTS under OR becomes an existence join") {
    checkJoin(s"SELECT * FROM l WHERE l.k = 3 OR EXISTS (SELECT 1 FROM r WHERE $same)")
  }

  test("a correlated EXISTS whose only condition is an RPC call over both sides") {
    checkJoin(
      "SELECT l.x FROM l WHERE EXISTS (SELECT 1 FROM r " +
        "WHERE demo_rpc(concat(l.x, ' :: ', r.y)) = 'demo: q :: q')")
  }

  test("an RPC call in a side of the join runs once per row") {
    // The left side is read twice by the rewrite; it is shared, so its call runs once per row.
    val sql =
      "SELECT a.k, a.v, r.y FROM (SELECT k, demo_rpc(x) AS v FROM l) a LEFT JOIN r " +
        "ON demo_rpc(concat(a.v, r.y)) = 'demo: demo: pp'"
    val df = spark.sql(sql)
    checkAnswer(df, reference(sql))
    val sideCalls = plans(df).collect {
      case n: RPCEvalExecTransformer
          if n.call.children.exists(_.references.exists(_.name == "x")) =>
        n.metrics("numOutputRows").value
    }
    assert(sideCalls == Seq(6L), df.queryExecution.executedPlan)
  }

  test("NOT IN with an RPC condition fails clearly") {
    val e = intercept[Exception](
      spark.sql(s"SELECT * FROM l WHERE k NOT IN (SELECT k FROM r WHERE $same)").collect())
    assert(messages(e).exists(_.contains("NOT IN")), messages(e))
  }
}
