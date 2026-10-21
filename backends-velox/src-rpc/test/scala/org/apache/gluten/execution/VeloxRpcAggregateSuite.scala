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

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.execution.aggregate.BaseAggregateExec
import org.apache.spark.sql.expression.{RPCFunctionResolver, UserDefinedAggregateFunction}
import org.apache.spark.sql.internal.SQLConf

/**
 * End-to-end tests of an aggregate function registered by an RPC library: the test plugin's
 * `demo_agg(varchar) -> varchar` (a group's non-NULL values, sorted and joined with ','), whose
 * intermediate type is varchar.
 */
class VeloxRpcAggregateSuite extends VeloxRpcSuiteBase {

  private def aggregates(df: DataFrame): Seq[HashAggregateExecTransformer] =
    plans(df).collect { case h: HashAggregateExecTransformer => h }

  /** Runs `sql`, checks it against `expected`, and that every aggregation of it is native. */
  private def checkNativeAggregate(sql: String, expected: Seq[Row]): DataFrame = {
    val df = spark.sql(sql)
    checkAnswer(df, expected)
    assert(aggregates(df).nonEmpty, df.queryExecution.executedPlan)
    assert(
      !plans(df).exists(p => p.isInstanceOf[BaseAggregateExec] && !p.isInstanceOf[GlutenPlan]),
      df.queryExecution.executedPlan)
    df
  }

  private def joined(values: Seq[String]): String = values.sorted.mkString(",")

  test("the demo plugin's aggregate is registered with its intermediate type") {
    assert(RPCFunctionResolver.aggregateNames == Seq("demo_agg"))
    val signature = RPCFunctionResolver.aggregateSignaturesOf("demo_agg").head
    assert(signature.intermediateType.simpleString == "string")
    assert(signature.returnType.simpleString == "string")
    assert(spark.catalog.functionExists("demo_agg"))
    // Companion functions are not callable by name.
    assert(!spark.catalog.functionExists("demo_agg_partial"))
  }

  test("a global aggregate runs natively in a partial and a final step") {
    val df = checkNativeAggregate(
      "SELECT demo_agg(a) FROM t",
      Seq(Row(joined((0 until 8).map(i => s"a$i")))))
    val modes = aggregates(df).flatMap(_.aggregateExpressions.map(_.mode)).map(_.toString).toSet
    assert(modes == Set("Partial", "Final"), df.queryExecution.executedPlan)
    assert(aggregates(df).flatMap(_.aggregateExpressions).forall(_.aggregateFunction match {
      case f: UserDefinedAggregateFunction => f.name == "demo_agg"
      case _ => false
    }))
  }

  test("GROUP BY across a shuffle with 4 partitions and several input files") {
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
      withTempPath {
        dir =>
          spark
            .range(0, 40)
            .selectExpr("cast(id % 5 as int) as g", "concat('v', id) as v")
            .repartition(4)
            .write
            .parquet(dir.getCanonicalPath)
          spark.read.parquet(dir.getCanonicalPath).createOrReplaceTempView("p")
          checkNativeAggregate(
            "SELECT g, demo_agg(v) FROM p GROUP BY g",
            (0 until 5).map(g => Row(g, joined((0 until 40).filter(_ % 5 == g).map(i => s"v$i")))))
      }
    }
  }

  test("NULL values contribute nothing; a group of NULLs and an empty input give NULL") {
    checkNativeAggregate(
      "SELECT k % 2, demo_agg(if(k % 2 = 1, null, a)) FROM t GROUP BY k % 2",
      Seq(Row(0, joined(Seq("a0", "a2", "a4", "a6"))), Row(1, null)))
    checkNativeAggregate("SELECT demo_agg(a) FROM t WHERE k < 0", Seq(Row(null)))
    checkNativeAggregate("SELECT k, demo_agg(a) FROM t WHERE k < 0 GROUP BY k", Nil)
  }

  test("beside built-in aggregates, with HAVING, and with an RPC call in its argument") {
    checkNativeAggregate(
      "SELECT k % 2, count(*), demo_agg(c) FROM t GROUP BY k % 2 HAVING count(*) > 0",
      Seq(Row(0, 4L, joined(Seq.fill(4)("x"))), Row(1, 4L, joined(Seq("c1", "c3", "c5", "c7"))))
    )
    val df = checkNativeAggregate(
      "SELECT demo_agg(demo_rpc(a)) FROM t",
      Seq(Row(joined((0 until 8).map(i => demo(s"a$i"))))))
    assert(rpcNodes(df).size == 1)
  }

  test("GROUPING SETS") {
    checkNativeAggregate(
      "SELECT k % 2 AS g, demo_agg(b) FROM t GROUP BY GROUPING SETS ((k % 2), ())",
      Seq(
        Row(0, joined(Seq(0, 2, 4, 6).map(i => s"b$i"))),
        Row(1, joined(Seq(1, 3, 5, 7).map(i => s"b$i"))),
        Row(null, joined((0 until 8).map(i => s"b$i")))
      )
    )
  }

  test("FILTER (WHERE ...) and DISTINCT") {
    checkNativeAggregate(
      "SELECT demo_agg(a) FILTER (WHERE k < 3) FROM t",
      Seq(Row(joined(Seq("a0", "a1", "a2")))))
    checkNativeAggregate(
      "SELECT k % 2, demo_agg(DISTINCT c) FROM t GROUP BY k % 2",
      Seq(Row(0, "x"), Row(1, joined(Seq("c1", "c3", "c5", "c7")))))
  }

  test("a global ORDER BY over its result runs the final aggregation once") {
    Seq("true", "false").foreach {
      aqe =>
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
          val df = spark.sql("SELECT k % 4 AS g, demo_agg(a) AS s FROM t GROUP BY k % 4 ORDER BY s")
          checkAnswer(df, (0 until 4).map(g => Row(g, joined(Seq(s"a$g", s"a${g + 4}")))))
          // The range exchange's sampling job reads the shuffled results instead of running the
          // final aggregation again: 4 groups are produced once.
          val finalRows = aggregates(df)
            .filter(_.aggregateExpressions.exists(_.mode.toString == "Final"))
            .map(_.metrics("aggOutputRows").value)
            .sum
          assert(finalRows == 4, s"aqe=$aqe ${df.queryExecution.executedPlan}")
        }
    }
  }

  test("a wrong number of arguments fails analysis") {
    val e = intercept[Exception](spark.sql("SELECT demo_agg(a, b) FROM t").collect())
    assert(messages(e).exists(_.contains("demo_agg takes no 2 arguments")), messages(e))
  }

  test("an aggregation that stays in vanilla Spark fails clearly") {
    // DISTINCT over a library aggregate plans its aggregation without the function's native
    // partial step only where Gluten falls back; a wrong argument type always fails validation.
    val e = intercept[Exception](spark.sql("SELECT demo_agg(k) FROM t").collect())
    assert(
      messages(e).exists(_.contains("Aggregate function demo_agg in")) &&
        messages(e).exists(_.contains("could not be offloaded")),
      messages(e))
  }
}
