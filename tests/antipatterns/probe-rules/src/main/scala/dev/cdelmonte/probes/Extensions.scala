package dev.cdelmonte.probes

import java.util.concurrent.atomic.AtomicInteger

import org.apache.spark.SparkException
import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical.{Filter, Join, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern._

/**
 * Counter buckets, accessible via Java system properties so a Python test
 * driver can read them with spark._jvm.System.getProperty(...).
 */
object Counters {
  val optimizerNoOpCalls = new AtomicInteger(0)
  val foreachVisits      = new AtomicInteger(0)
  val pruningVisits      = new AtomicInteger(0)
  val checkCalls         = new AtomicInteger(0)
  val memoHits           = new AtomicInteger(0)
  val memoMisses         = new AtomicInteger(0)
  val runtimeCalls       = new AtomicInteger(0)
  val listenerSuccess    = new AtomicInteger(0)
  val listenerFailure    = new AtomicInteger(0)

  def reset(): Unit = {
    optimizerNoOpCalls.set(0)
    foreachVisits.set(0)
    pruningVisits.set(0)
    checkCalls.set(0)
    memoHits.set(0)
    memoMisses.set(0)
    runtimeCalls.set(0)
    listenerSuccess.set(0)
    listenerFailure.set(0)
    publish()
  }

  def publish(): Unit = {
    System.setProperty("probes.optimizerNoOpCalls",
      optimizerNoOpCalls.get().toString)
    System.setProperty("probes.foreachVisits",
      foreachVisits.get().toString)
    System.setProperty("probes.pruningVisits",
      pruningVisits.get().toString)
    System.setProperty("probes.checkCalls", checkCalls.get().toString)
    System.setProperty("probes.memoHits", memoHits.get().toString)
    System.setProperty("probes.memoMisses", memoMisses.get().toString)
    System.setProperty("probes.runtimeCalls", runtimeCalls.get().toString)
    System.setProperty("probes.listenerSuccess", listenerSuccess.get().toString)
    System.setProperty("probes.listenerFailure", listenerFailure.get().toString)
  }
}

/** §1: optimizer rule that throws on cartesian inner join. */
object ThrowOptimizerRule extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = plan transform {
    case Join(_, _, Inner, None, _) =>
      throw new SparkException(
        "BlockCartesian(optimizer): cartesian product detected")
  }
}

class ThrowOptimizerExtension extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    extensions.injectOptimizerRule { _ => ThrowOptimizerRule }
  }
}

/** §1: equivalent CheckRule (post-analysis). */
case class ThrowCheckRule(session: SparkSession)
  extends (LogicalPlan => Unit) {
  override def apply(plan: LogicalPlan): Unit = {
    plan.foreach {
      case Join(_, _, Inner, None, _) =>
        throw new SparkException(
          "BlockCartesian(check): cartesian product detected")
      case _ =>
    }
  }
}

class ThrowCheckExtension extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    extensions.injectCheckRule { session => ThrowCheckRule(session) }
  }
}

/** §2: no-op optimizer rule that increments a counter every call. */
object NoOpCountingRule extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = {
    Counters.optimizerNoOpCalls.incrementAndGet()
    Counters.publish()
    plan
  }
}

class NoOpCountingExtension extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    extensions.injectOptimizerRule { _ => NoOpCountingRule }
  }
}

/** §4a: a check-rule using `foreach`. Counts every visited node. */
case class ForeachInspectRule(session: SparkSession)
  extends (LogicalPlan => Unit) {
  override def apply(plan: LogicalPlan): Unit = {
    plan.foreach { _ =>
      Counters.foreachVisits.incrementAndGet()
    }
    Counters.publish()
  }
}

class ForeachInspectExtension extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    extensions.injectCheckRule { session => ForeachInspectRule(session) }
  }
}

/** §4b: same logic, with `transformDownWithPruning` and a node-pattern test. */
case class PruningInspectRule(session: SparkSession)
  extends (LogicalPlan => Unit) {
  override def apply(plan: LogicalPlan): Unit = {
    plan.transformDownWithPruning(_.containsAnyPattern(FILTER)) {
      case f: Filter =>
        Counters.pruningVisits.incrementAndGet()
        f
      case other =>
        Counters.pruningVisits.incrementAndGet()
        other
    }
    Counters.publish()
  }
}

class PruningInspectExtension extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    extensions.injectCheckRule { session => PruningInspectRule(session) }
  }
}

/** §2: check rule that increments a counter every call. */
case class CountingCheckRule(session: SparkSession)
  extends (LogicalPlan => Unit) {
  override def apply(plan: LogicalPlan): Unit = {
    Counters.checkCalls.incrementAndGet()
    Counters.publish()
  }
}

class CountingCheckExtension extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    extensions.injectCheckRule { session => CountingCheckRule(session) }
  }
}

/**
 * §3: optimizer rule that remembers the last plan by identity. A hit means
 * the rule received the same object as in the previous call.
 */
object IdentityMemoRule extends Rule[LogicalPlan] {
  @volatile private var lastSeen: LogicalPlan = _

  def reset(): Unit = { lastSeen = null }

  def apply(plan: LogicalPlan): LogicalPlan = {
    if (plan eq lastSeen) Counters.memoHits.incrementAndGet()
    else Counters.memoMisses.incrementAndGet()
    lastSeen = plan
    Counters.publish()
    plan
  }
}

class IdentityMemoExtension extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    extensions.injectOptimizerRule { _ => IdentityMemoRule }
  }
}

/** §3: runtime (AQE) optimizer rule that increments a counter every call. */
object RuntimeCountingRule extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = {
    Counters.runtimeCalls.incrementAndGet()
    Counters.publish()
    plan
  }
}

/** §3: one normal optimizer rule and one runtime optimizer rule, both counted. */
class AqeCountingExtension extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    extensions.injectOptimizerRule { _ => NoOpCountingRule }
    extensions.injectRuntimeOptimizerRule { _ => RuntimeCountingRule }
  }
}

/**
 * §3: optimizer rule that keeps a call count in a ThreadLocal. On each call it
 * appends "thread name, thread id, value found" to the file named by the
 * environment variable PROBES_THREAD_LOG.
 */
object ThreadLocalProbeRule extends Rule[LogicalPlan] {
  private val calls = new ThreadLocal[Integer]

  def apply(plan: LogicalPlan): LogicalPlan = {
    val found = Option(calls.get()).map(_.intValue).getOrElse(0)
    calls.set(found + 1)
    Option(System.getenv("PROBES_THREAD_LOG")).foreach { path =>
      val t = Thread.currentThread()
      val out = new java.io.FileWriter(path, true)
      try out.write(s"${t.getName}\t${t.getId}\t$found\n") finally out.close()
    }
    plan
  }
}

class ThreadLocalProbeExtension extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    extensions.injectOptimizerRule { _ => ThreadLocalProbeRule }
  }
}

/** §2: listener that counts its onSuccess and onFailure calls. */
class CountingListener extends org.apache.spark.sql.util.QueryExecutionListener {
  override def onSuccess(funcName: String,
      qe: org.apache.spark.sql.execution.QueryExecution, durationNs: Long): Unit = {
    Counters.listenerSuccess.incrementAndGet()
    Counters.publish()
  }
  override def onFailure(funcName: String,
      qe: org.apache.spark.sql.execution.QueryExecution, exception: Exception): Unit = {
    Counters.listenerFailure.incrementAndGet()
    Counters.publish()
  }
}

/**
 * §2: optimizer rule that looks for inner joins without a condition. On each
 * call it appends "root node, joins seen by foreach, joins seen by
 * foreachWithSubqueries" to the file named by PROBES_PROBE_LOG.
 */
object SubqueryProbeRule extends Rule[LogicalPlan] {
  private def isCartesian(p: LogicalPlan): Boolean = p match {
    case Join(_, _, Inner, None, _) => true
    case _ => false
  }

  def apply(plan: LogicalPlan): LogicalPlan = {
    var direct = 0
    var withSubqueries = 0
    plan.foreach(p => if (isCartesian(p)) direct += 1)
    plan.foreachWithSubqueries(p => if (isCartesian(p)) withSubqueries += 1)
    Option(System.getenv("PROBES_PROBE_LOG")).foreach { path =>
      val out = new java.io.FileWriter(path, true)
      try out.write(s"${plan.nodeName}\t$direct\t$withSubqueries\n") finally out.close()
    }
    plan
  }
}

class SubqueryProbeExtension extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    extensions.injectOptimizerRule { _ => SubqueryProbeRule }
  }
}
