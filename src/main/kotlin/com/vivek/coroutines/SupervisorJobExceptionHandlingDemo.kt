package com.vivek.coroutines

import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.supervisorScope

// ---------------------------------------------------------------------------
// SupervisorJobExceptionHandlingDemo.kt
//
// Demonstrates structured concurrency with SupervisorJob and
// CoroutineExceptionHandler, contrasted against a plain Job.
//
// Key insight
// -----------
// A regular Job propagates child failures upward: when one child throws, the
// parent cancels every other child. SupervisorJob breaks that propagation so
// each child is independently supervised — a failure in one sibling does NOT
// cancel the others. This is the right choice any time you are managing a
// fleet of independent coroutines (parallel API calls, background workers)
// and you want partial failures to be handled locally rather than causing a
// cascading shutdown.
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Section 1 – CoroutineExceptionHandler
//
// CoroutineExceptionHandler is the last-resort handler for *uncaught*
// exceptions propagating through the coroutine hierarchy. It is installed on
// a scope and fires when no child handler has already dealt with the
// exception. Use it for logging, crash-reporting, or graceful cleanup rather
// than for business-logic error recovery.
// ---------------------------------------------------------------------------

/**
 * A [CoroutineExceptionHandler] that logs uncaught exceptions.
 *
 * In production this would call your crash-reporter (Firebase Crashlytics,
 * Sentry, etc.) instead of printing to stdout.
 */
val globalExceptionHandler = CoroutineExceptionHandler { context, throwable ->
    println("[ExceptionHandler] Caught uncaught exception in $context: ${throwable.message}")
}

// ---------------------------------------------------------------------------
// Section 2 – Regular Job: one failure cancels siblings
//
// With a plain Job, the coroutine hierarchy forms a single failure domain.
// The moment child B throws, the parent propagates CancellationException to
// child A, and A is cancelled before it can finish.
// ---------------------------------------------------------------------------

/**
 * Demonstrates how a plain [Job] makes all siblings share a single failure
 * domain. If any child throws, the parent cancels the remaining children.
 *
 * Run this and observe that "A finished" is never printed when B fails first.
 */
suspend fun demoRegularJobCancelsSiblings() {
    println("\n=== Regular Job: sibling failure causes cascade cancellation ===")
    try {
        coroutineScope {                        // backed by a regular Job
            launch {
                delay(200)
                println("[Regular-A] Finished work successfully")
            }
            launch {
                delay(50)
                println("[Regular-B] About to throw…")
                throw RuntimeException("B exploded")
            }
        }
    } catch (e: Exception) {
        // coroutineScope re-throws the first child exception after cancelling
        // all remaining children.
        println("[Regular] Scope caught: ${e.message} — A was cancelled before it could finish")
    }
}

// ---------------------------------------------------------------------------
// Section 3 – SupervisorJob: siblings survive each other's failures
//
// supervisorScope (or CoroutineScope(SupervisorJob())) converts each direct
// child into an independent supervision unit. A child failure is reported to
// the CoroutineExceptionHandler (or the parent if there is none) but it does
// NOT cancel sibling coroutines.
// ---------------------------------------------------------------------------

/**
 * Demonstrates how [SupervisorJob] isolates child failures.
 *
 * Child B throws, but child A still runs to completion because the supervisor
 * semantics prevent the failure from propagating sideways.
 */
suspend fun demoSupervisorJobIsolatesFailures() {
    println("\n=== SupervisorJob: sibling failure is isolated ===")
    supervisorScope {                           // each child is independent
        launch(globalExceptionHandler) {
            delay(200)
            println("[Supervisor-A] Finished work successfully — not cancelled by B's failure")
        }
        launch(globalExceptionHandler) {
            delay(50)
            println("[Supervisor-B] About to throw…")
            throw RuntimeException("B exploded, but A will survive")
        }
    }
    println("[Supervisor] Scope completed normally after B's failure was isolated")
}

// ---------------------------------------------------------------------------
// Section 4 – Real-world scenario: parallel API calls
//
// A common Android/backend pattern is to fan-out multiple network requests
// concurrently and collect their results. If one endpoint is down, we want
// the other results rather than a total failure. SupervisorJob + async +
// runCatching is the idiomatic Kotlin approach.
// ---------------------------------------------------------------------------

/** Simulates a successful API response after a network delay. */
private suspend fun fetchUserProfile(userId: String): String {
    delay(100)
    return "Profile(id=$userId, name=Vivek)"
}

/** Simulates a flaky API that fails intermittently. */
private suspend fun fetchUserRecommendations(userId: String): String {
    delay(80)
    throw RuntimeException("Recommendations service is unavailable")
}

/** Simulates a successful API response. */
private suspend fun fetchUserNotifications(userId: String): String {
    delay(120)
    return "Notifications(count=5, userId=$userId)"
}

/**
 * Fetches three independent data sources in parallel.
 *
 * Uses [SupervisorJob] so that the recommendations failure does not cancel
 * the profile or notifications fetches. Each result is wrapped in [Result]
 * so callers can decide how to handle partial failures (e.g. show cached
 * data for the failed section while rendering the rest of the screen).
 *
 * @param userId the user whose data to fetch.
 * @return a [DashboardData] with individual [Result] wrappers per source.
 */
suspend fun fetchDashboardData(userId: String): DashboardData {
    return supervisorScope {
        // async + runCatching means each deferred captures its own failure
        // without propagating it to the supervisor scope.
        val profileDeferred = async { runCatching { fetchUserProfile(userId) } }
        val recommendationsDeferred = async { runCatching { fetchUserRecommendations(userId) } }
        val notificationsDeferred = async { runCatching { fetchUserNotifications(userId) } }

        DashboardData(
            profile = profileDeferred.await(),
            recommendations = recommendationsDeferred.await(),
            notifications = notificationsDeferred.await(),
        )
    }
}

/**
 * Holds the results of three parallel API calls, each independently
 * represented as a [Result] to support partial-success rendering.
 */
data class DashboardData(
    val profile: Result<String>,
    val recommendations: Result<String>,
    val notifications: Result<String>,
)

// ---------------------------------------------------------------------------
// Section 5 – CoroutineScope with explicit SupervisorJob
//
// When you manage a scope manually (e.g. in a ViewModel or a service), you
// construct it as CoroutineScope(SupervisorJob() + dispatcher + handler).
// The SupervisorJob() call returns the Job that anchors the scope; the scope
// stays alive until you explicitly cancel it.
// ---------------------------------------------------------------------------

/**
 * Simulates a long-lived component (e.g. a ViewModel or background service)
 * that supervises multiple independent workers.
 *
 * The scope outlives individual child failures. Workers are restarted or
 * replaced without tearing down the whole component.
 */
class WorkerSupervisor {

    /**
     * The scope used to launch all workers.
     *
     * [SupervisorJob] ensures that if one worker fails, the scope (and all
     * other workers) remain alive. [globalExceptionHandler] handles logging
     * of any uncaught failure.
     */
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default + globalExceptionHandler)

    /** Launches a named worker that may fail. */
    fun launchWorker(name: String, failAfterMs: Long? = null) {
        scope.launch {
            println("[WorkerSupervisor] $name started")
            if (failAfterMs != null) {
                delay(failAfterMs)
                throw RuntimeException("$name failed intentionally after ${failAfterMs}ms")
            }
            delay(300)
            println("[WorkerSupervisor] $name completed normally")
        }
    }

    /** Cancels the entire scope and all running workers. */
    fun shutdown() {
        scope.coroutineContext[Job]?.cancel()
        println("[WorkerSupervisor] Scope shut down")
    }
}

// ---------------------------------------------------------------------------
// main – runs all demos sequentially
// ---------------------------------------------------------------------------

fun main() = runBlocking {
    // 1. Regular Job: cascading cancellation
    demoRegularJobCancelsSiblings()

    // 2. SupervisorJob: isolated failures
    demoSupervisorJobIsolatesFailures()

    // 3. Real-world parallel API calls with partial failure handling
    println("\n=== Parallel API calls with partial failure tolerance ===")
    val dashboard = fetchDashboardData("user-42")
    println("[Dashboard] Profile       : ${dashboard.profile.getOrDefault("N/A")}")
    println("[Dashboard] Recommendations: ${dashboard.recommendations.exceptionOrNull()?.message ?: dashboard.recommendations.getOrNull()}")
    println("[Dashboard] Notifications : ${dashboard.notifications.getOrDefault("N/A")}")

    // 4. Long-lived supervised scope
    println("\n=== Long-lived WorkerSupervisor ===")
    val supervisor = WorkerSupervisor()
    supervisor.launchWorker("analytics-worker")
    supervisor.launchWorker("sync-worker", failAfterMs = 100)
    supervisor.launchWorker("upload-worker")
    delay(500)                                  // let all workers run
    supervisor.shutdown()

    println("\nAll demos complete.")
}
