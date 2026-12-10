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
package org.apache.gluten.extension

import org.apache.spark.sql.catalyst.analysis.DeduplicateRelations
import org.apache.spark.sql.catalyst.expressions.{Alias, And, Attribute, AttributeMap, AttributeReference, EqualNullSafe, EqualTo, Exists, Expression, InSubquery, ListQuery, Literal, Not, PredicateHelper}
import org.apache.spark.sql.catalyst.plans.{ExistenceJoin, FullOuter, Inner, JoinType, LeftAnti, LeftOuter, LeftSemi, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, CTERelationDef, CTERelationRef, Filter, HintInfo, Join, JoinHint, LogicalPlan, Project, WithCTE}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.types.BooleanType

import scala.collection.mutable

/**
 * Rewrites a join whose condition holds an RPC call, other than an inner or cross join, into joins
 * whose conditions hold none, so that the call runs in an RPC operator over the rows of an inner
 * join (which is how an inner join's call runs, [[NormalizeRPCPositions]]).
 *
 * The condition `c` of `L join R` reads some columns of each side: `lc` of `L` and `rc` of `R`. The
 * pairs that satisfy it are computed once, over the distinct values of those columns:
 *
 * {{{
 *   P = Filter(c's RPC conjuncts,
 *         Join(distinct lc of L, distinct rc of R, Inner, c's other conjuncts))
 * }}}
 *
 * Then each join type joins `L` and `R` back to `P`, on null-safe equality of `lc` and `rc`:
 *
 *   - left semi: `L ⋉ P`; left anti: `L ▷ P`; existence: `L` existence-joined to `P`;
 *   - left outer: `L ⟕ (P ⋈ R)`; right outer: `(L ⋈ P) ⟖ R`;
 *   - full outer: `(L ⟕ P) ⟗ R`, where only rows of the left outer join that found a pair match.
 *
 * `P` holds each pair of values once, so each matching pair of rows comes out once, as with the
 * original join; and each value pair is sent to the RPC function once. A side that is read twice
 * (by `P` and by the join back) is copied with new attributes if it is deterministic, and shared
 * through a CTE otherwise, so that its own RPC calls run once.
 */
object RewriteRPCJoins extends PredicateHelper {
  import RPCRules._

  def canRewrite(joinType: JoinType): Boolean = joinType match {
    case LeftSemi | LeftAnti | LeftOuter | RightOuter | FullOuter | ExistenceJoin(_) => true
    case _ => false
  }

  /** The rewritten join, with the output of `j`. */
  def apply(j: Join): LogicalPlan = {
    val condition = j.condition.get
    val (left, right) = (j.left, j.right)
    val lc = condition.references.filter(left.outputSet.contains).toSeq.distinct
    val rc = condition.references.filter(right.outputSet.contains).toSeq.distinct
    val other =
      condition.references.filterNot(a => left.outputSet.contains(a) || right.outputSet.contains(a))
    if (other.nonEmpty) {
      fail(
        s"An RPC call in a ${j.joinType.sql} join condition reads ${other.map(_.sql).mkString(", ")}, which neither side of the join has.")
    }

    val ctes = mutable.ArrayBuffer[CTERelationDef]()
    // Each side, once more for P: the same rows under new attributes.
    val (leftOnce, leftForPairs, leftMap) = twice(left, ctes)
    val (rightOnce, rightForPairs, rightMap) = twice(right, ctes)
    val pairs = pairRelation(condition, lc, rc, leftForPairs, leftMap, rightForPairs, rightMap)
    val plc = lc.map(a => leftMap(a))
    val prc = rc.map(a => rightMap(a))

    def on(keys: Seq[Attribute], pairKeys: Seq[Attribute]): Option[Expression] =
      keys.zip(pairKeys).map { case (a, b) => EqualNullSafe(a, b): Expression }.reduceOption(And)

    val joined: LogicalPlan = j.joinType match {
      case LeftSemi | LeftAnti | ExistenceJoin(_) =>
        Join(leftOnce, pairs, j.joinType, on(lc, plc), j.hint)
      case LeftOuter =>
        val matched = Join(pairs, rightOnce, Inner, on(prc, rc), JoinHint.NONE)
        Join(leftOnce, matched, LeftOuter, on(lc, plc), j.hint)
      case RightOuter =>
        val matched = Join(leftOnce, pairs, Inner, on(lc, plc), JoinHint.NONE)
        Join(matched, rightOnce, RightOuter, on(prc, rc), j.hint)
      case FullOuter =>
        // A left row without a pair has a NULL marker: it must not match a right row.
        val marker = AttributeReference("__rpc_pair", BooleanType, nullable = false)()
        val marked =
          Project(pairs.output :+ Alias(Literal(true), marker.name)(marker.exprId), pairs)
        val withPairs = Join(leftOnce, marked, LeftOuter, on(lc, plc), JoinHint.NONE)
        val cond =
          (marker.withNullability(true) +: on(prc, rc).toSeq).reduce(And)
        Join(withPairs, rightOnce, FullOuter, Some(cond), j.hint)
      case other => fail(s"Unexpected join type ${other.sql} for an RPC join rewrite.")
    }
    // The original output (attribute ids and nullability) from the new join's output.
    val byId = joined.output.map(a => a.exprId -> a).toMap
    val result = Project(j.output.map(a => byId(a.exprId)), joined)
    if (ctes.isEmpty) result else WithCTE(result, ctes.toSeq)
  }

  /**
   * `plan` for its first use (same attributes) and for its second (new attributes), with the map
   * from its attributes to those of the second.
   */
  private def twice(
      plan: LogicalPlan,
      ctes: mutable.ArrayBuffer[CTERelationDef])
      : (LogicalPlan, LogicalPlan, AttributeMap[Attribute]) = {
    val (once, copy) = if (plan.deterministic) {
      (plan, DeduplicateRelations(Join(plan, plan, Inner, None, JoinHint.NONE)).children(1))
    } else {
      val definition = CTERelationDef(plan)
      ctes += definition
      val ref = CTERelationRef(definition.id, _resolved = true, plan.output, plan.isStreaming)
      (ref, ref.newInstance())
    }
    (once, copy, AttributeMap(plan.output.zip(copy.output)))
  }

  private def pairRelation(
      condition: Expression,
      lc: Seq[Attribute],
      rc: Seq[Attribute],
      left: LogicalPlan,
      leftMap: AttributeMap[Attribute],
      right: LogicalPlan,
      rightMap: AttributeMap[Attribute]): LogicalPlan = {
    val mapped = condition.transform {
      case a: Attribute if leftMap.contains(a) => leftMap(a)
      case a: Attribute if rightMap.contains(a) => rightMap(a)
    }
    val (withRPC, rest) =
      splitConjunctivePredicates(mapped).partition(e => containsRPC(e) || !e.deterministic)
    // The distinct values of the columns read; of a constant if none is read, so that an empty
    // side still has no pairs.
    def distinct(cols: Seq[Attribute], plan: LogicalPlan): LogicalPlan =
      if (cols.nonEmpty) {
        Aggregate(cols, cols, plan)
      } else {
        val one = Alias(Literal(true), "__rpc_nonempty")()
        Aggregate(Seq(one.toAttribute), Seq(one.toAttribute), Project(Seq(one), plan))
      }
    val values = Join(
      distinct(lc.map(leftMap(_)), left),
      distinct(rc.map(rightMap(_)), right),
      Inner,
      rest.reduceOption(And),
      JoinHint.NONE)
    Filter(withRPC.reduce(And), values)
  }
}

/**
 * Optimizer rule: rewrites a predicate subquery (`EXISTS`, `NOT EXISTS`, `IN`) in a filter whose
 * correlated condition holds an RPC call into a join, as Spark's `RewritePredicateSubquery` does,
 * and that join with [[RewriteRPCJoins]]. Spark rewrites predicate subqueries into joins only after
 * the RPC calls are extracted, and such a call reads columns of both sides of the join.
 *
 * A top-level `EXISTS` or `IN` becomes a left semi join, a `NOT EXISTS` a left anti join, and an
 * `EXISTS` elsewhere in the condition an existence join. A `NOT IN` with such a call fails.
 */
object RewriteRPCPredicateSubqueries extends Rule[LogicalPlan] with PredicateHelper {
  import RPCRules._

  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformUp {
    case f @ Filter(condition, child)
        if splitConjunctivePredicates(condition).exists(hasRPCSubquery) =>
      val (subqueries, rest) = splitConjunctivePredicates(condition).partition(hasRPCSubquery)
      // The other conjuncts: deterministic ones below the joins, the others (RPC calls) above.
      val (below, above) = rest.partition(_.deterministic)
      var current = below.reduceOption(And).map(Filter(_, child)).getOrElse(child)
      val remaining = mutable.ArrayBuffer[Expression]()
      subqueries.foreach {
        case Exists(sub, _, _, joinCond, hint) if hasRPC(joinCond) =>
          current = rewrite(current, sub, LeftSemi, joinCond, hint)
        case Not(Exists(sub, _, _, joinCond, hint)) if hasRPC(joinCond) =>
          current = rewrite(current, sub, LeftAnti, joinCond, hint)
        case InSubquery(values, ListQuery(sub, _, _, _, joinCond, hint)) if hasRPC(joinCond) =>
          val conditions = values.zip(sub.output).map { case (v, s) => EqualTo(v, s) } ++ joinCond
          current = rewrite(current, sub, LeftSemi, conditions, hint)
        case Not(InSubquery(_, ListQuery(sub, _, _, _, joinCond, _))) if hasRPC(joinCond) =>
          fail(
            "An RPC call in the correlated condition of a NOT IN subquery is not supported; " +
              "use NOT EXISTS.")
        case e =>
          remaining += e.transformUp {
            case Exists(sub, _, _, joinCond, hint) if hasRPC(joinCond) =>
              val exists = AttributeReference("exists", BooleanType, nullable = false)()
              current = rewrite(current, sub, ExistenceJoin(exists), joinCond, hint)
              exists
          }
      }
      val filtered =
        (remaining ++ above).reduceOption(And).map(Filter(_, current)).getOrElse(current)
      if (filtered.output == f.output) filtered else Project(f.output, filtered)
  }

  private def hasRPC(conditions: Seq[Expression]): Boolean = conditions.exists(containsRPC)

  private def hasRPCSubquery(e: Expression): Boolean = e.exists {
    case s: Exists => hasRPC(s.joinCond)
    case s: ListQuery => hasRPC(s.joinCond)
    case _ => false
  }

  private def rewrite(
      outer: LogicalPlan,
      sub: LogicalPlan,
      joinType: JoinType,
      conditions: Seq[Expression],
      hint: Option[HintInfo]): LogicalPlan = {
    if (outer.outputSet.intersect(sub.outputSet).nonEmpty) {
      fail("An RPC call in a correlated subquery over the same relation as the outer query is not supported.")
    }
    RewriteRPCJoins(Join(outer, sub, joinType, conditions.reduceOption(And), JoinHint(None, hint)))
  }
}
