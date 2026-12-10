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
package org.apache.spark.sql.expression

import org.apache.gluten.expression.ConverterUtils
import org.apache.gluten.extension.injector.FunctionDescription

import org.apache.spark.internal.Logging
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.analysis.FunctionRegistry
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Expression, ExpressionInfo}
import org.apache.spark.sql.types.{DataType, StructType}

import java.util.Locale

import scala.collection.mutable

/**
 * One signature of a native RPC function. A signature can use type variables, so only the arity is
 * always known: `argTypes(i)` is `None` for an argument whose type is a variable. Native validation
 * checks the argument types; the JVM only binds by arity.
 */
case class RPCFunctionSignature(
    returnType: DataType,
    argTypes: Seq[Option[DataType]],
    variableArity: Boolean,
    deterministic: Boolean) {

  def arityMatches(numArgs: Int): Boolean =
    if (variableArity) numArgs >= argTypes.size - 1 else numArgs == argTypes.size

  override def toString: String = {
    val args = argTypes.map(_.map(_.simpleString).getOrElse("?"))
    val shown = if (variableArity) args.init :+ (args.last + "...") else args
    s"(${shown.mkString(", ")}) -> ${returnType.simpleString}"
  }
}

/**
 * One signature of an aggregate function registered by a library loaded through `rpcLibraryPaths`.
 * As for an RPC function, argument types may be type variables (`None`); the intermediate type,
 * which the partial aggregation outputs, is concrete.
 */
case class RPCAggregateFunctionSignature(
    returnType: DataType,
    intermediateType: DataType,
    argTypes: Seq[Option[DataType]],
    variableArity: Boolean) {

  def arityMatches(numArgs: Int): Boolean =
    if (variableArity) numArgs >= argTypes.size - 1 else numArgs == argTypes.size

  override def toString: String = {
    val args = argTypes.map(_.map(_.simpleString).getOrElse("?"))
    val shown = if (variableArity) args.init :+ (args.last + "...") else args
    s"(${shown.mkString(", ")}) -> ${returnType.simpleString} " +
      s"(intermediate ${intermediateType.simpleString})"
  }
}

/**
 * The RPC functions of the libraries loaded through `rpcLibraryPaths`, as exported by the native
 * RPC function registry on the driver, and the aggregate functions those libraries registered.
 * Native code calls [[registerRPCFunction]] by this class path; keep it stable.
 */
object RPCFunctionResolver extends Logging {
  private val signatures = mutable.LinkedHashMap[String, mutable.ListBuffer[RPCFunctionSignature]]()
  private val aggregateSignatures =
    mutable.LinkedHashMap[String, mutable.ListBuffer[RPCAggregateFunctionSignature]]()

  /**
   * Builds the placeholder expression of a resolved call. The RPC component sets it, so that the
   * resolver does not depend on the planner classes. Unset, the functions are not injected.
   */
  @volatile private var callBuilder: Option[(String, Seq[Expression], DataType) => Expression] =
    None

  // Called by JNI.
  def registerRPCFunction(
      name: String,
      returnType: Array[Byte],
      concreteArgTypes: Array[Byte],
      argIsConcrete: Array[Boolean],
      variableArity: Boolean,
      deterministic: Boolean): Unit = {
    val concrete = ConverterUtils.parseFromBytes(concreteArgTypes).dataType match {
      case s: StructType => s.fields.map(_.dataType).iterator
      case other => throw new IllegalArgumentException(s"Expected a struct, got $other")
    }
    val argTypes = argIsConcrete.map(isConcrete => if (isConcrete) Some(concrete.next()) else None)
    registerRPCFunction(
      name,
      RPCFunctionSignature(
        ConverterUtils.parseFromBytes(returnType).dataType,
        argTypes.toSeq,
        variableArity,
        deterministic))
  }

  def registerRPCFunction(name: String, signature: RPCFunctionSignature): Unit = synchronized {
    signatures.getOrElseUpdate(name, mutable.ListBuffer()) += signature
    logInfo(s"Registered RPC function: $name$signature")
  }

  // Called by JNI.
  def registerRPCAggregateFunction(
      name: String,
      returnType: Array[Byte],
      intermediateType: Array[Byte],
      concreteArgTypes: Array[Byte],
      argIsConcrete: Array[Boolean],
      variableArity: Boolean): Unit = {
    val concrete = ConverterUtils.parseFromBytes(concreteArgTypes).dataType match {
      case s: StructType => s.fields.map(_.dataType).iterator
      case other => throw new IllegalArgumentException(s"Expected a struct, got $other")
    }
    val argTypes = argIsConcrete.map(isConcrete => if (isConcrete) Some(concrete.next()) else None)
    registerRPCAggregateFunction(
      name,
      RPCAggregateFunctionSignature(
        ConverterUtils.parseFromBytes(returnType).dataType,
        ConverterUtils.parseFromBytes(intermediateType).dataType,
        argTypes.toSeq,
        variableArity)
    )
  }

  def registerRPCAggregateFunction(name: String, signature: RPCAggregateFunctionSignature): Unit =
    synchronized {
      aggregateSignatures.getOrElseUpdate(name, mutable.ListBuffer()) += signature
      logInfo(s"Registered RPC library aggregate function: $name$signature")
    }

  def names: Seq[String] = synchronized(signatures.keys.toSeq)

  def aggregateNames: Seq[String] = synchronized(aggregateSignatures.keys.toSeq)

  def aggregateSignaturesOf(name: String): Seq[RPCAggregateFunctionSignature] =
    synchronized(aggregateSignatures.get(name).map(_.toList).getOrElse(Nil))

  /**
   * A call of the aggregate function `name`: Gluten's [[UserDefinedAggregateFunction]], which runs
   * natively in the hash aggregation, in its partial and final steps through the function's
   * companion functions. The first signature with this arity gives the return and the intermediate
   * type; native validation checks the argument types.
   */
  def aggregateCall(name: String, children: Seq[Expression]): UserDefinedAggregateFunction = {
    val all = aggregateSignaturesOf(name)
    val signature = all.find(_.arityMatches(children.size)).getOrElse {
      throw analysisError(
        s"Aggregate function $name takes no ${children.size} arguments. " +
          s"Signatures: ${all.mkString("; ")}")
    }
    val buffer = signature.intermediateType match {
      case StructType(fields) =>
        fields.toSeq.zipWithIndex.map {
          case (f, i) => AttributeReference(s"agg_inter_$i", f.dataType, f.nullable)()
        }
      case t => Seq(AttributeReference("agg_inter", t)())
    }
    UserDefinedAggregateFunction(name, signature.returnType, nullable = true, children, buffer)
  }

  def signaturesOf(name: String): Seq[RPCFunctionSignature] =
    synchronized(signatures.get(name).map(_.toList).getOrElse(Nil))

  def setCallBuilder(builder: (String, Seq[Expression], DataType) => Expression): Unit = {
    callBuilder = Some(builder)
  }

  /**
   * Names that another component registers itself, with its own function builder. They are not
   * injected here. (Gluten injects the rules of a component before those of the components it
   * depends on, and Spark keeps the last builder of a name, so a dependent component's own
   * injection would otherwise be replaced.)
   */
  private val reserved = mutable.Set[String]()

  def reserveName(name: String): Unit = synchronized(reserved += name.toLowerCase(Locale.ROOT))

  def isReserved(name: String): Boolean = synchronized(reserved(name.toLowerCase(Locale.ROOT)))

  /**
   * The return type of `name` called with `numArgs` arguments: that of the first signature with
   * this arity.
   */
  def resolveReturnType(name: String, numArgs: Int): DataType = {
    val all = signaturesOf(name)
    all.find(_.arityMatches(numArgs)).map(_.returnType).getOrElse {
      throw analysisError(
        s"RPC function $name takes no $numArgs arguments. Signatures: ${all.mkString("; ")}")
    }
  }

  /**
   * An analysis error with a plain message, for the RPC planning rules. Spark 4 has no message-only
   * constructor; the error-class one exists in every supported version, and the message of this
   * error class is the message alone.
   */
  def analysisError(message: String): AnalysisException =
    new AnalysisException("_LEGACY_ERROR_TEMP_1332", Map("errorMessage" -> message))

  /**
   * One Spark function per RPC function and per aggregate function, with the same filters as
   * [[UDFResolver.getFunctionDescriptions]]: names with a dot, names that shadow a Spark built-in,
   * and names that differ only in case are skipped, and so are reserved names. An aggregate
   * function whose name is also an RPC function's is skipped.
   */
  def getFunctionDescriptions: Seq[FunctionDescription] = {
    val build = callBuilder match {
      case Some(b) => b
      case None => return Nil
    }
    val rpcNames = names.toSet
    val aggregates = aggregateNames.filterNot(rpcNames).toSet
    val candidates =
      (names ++ aggregates).filterNot(_.contains(".")).filterNot(isReserved).sorted
    val byLowerCase = candidates.groupBy(_.toLowerCase(Locale.ROOT))

    val (ambiguous, distinct) =
      candidates.partition(name => byLowerCase(name.toLowerCase(Locale.ROOT)).size > 1)

    val (shadowing, injectable) =
      distinct.partition(name => FunctionRegistry.builtin.functionExists(FunctionIdentifier(name)))

    ambiguous.foreach(
      name =>
        logWarning(
          s"Not registering RPC function '$name' by name: it differs only in case from another " +
            "RPC function, and Spark function names are case-insensitive."))

    shadowing.foreach(
      name =>
        logWarning(
          s"Not registering RPC function '$name' by name: it shadows a Spark built-in."))

    candidates.filter(_.contains(".")).foreach(
      name => logWarning(s"Not registering RPC function '$name' by name: it contains a dot."))

    injectable.map {
      name =>
        val builder: Seq[Expression] => Expression =
          if (aggregates(name)) {
            children => aggregateCall(name, children)
          } else {
            children => build(name, children, resolveReturnType(name, children.size))
          }
        (FunctionIdentifier(name), new ExpressionInfo(getClass.getName, name), builder)
    }
  }
}
