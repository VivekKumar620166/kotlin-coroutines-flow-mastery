package com.vivek.coroutines

import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.FlowPreview
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.buffer
import kotlinx.coroutines.flow.conflate
import kotlinx.coroutines.flow.debounce
import kotlinx.coroutines.flow.flatMapLatest
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking

// ---------------------------------------------------------------------------
// FlowBackpressureDemo.kt
//
// Demonstrates four Flow operators that address backpressure — the condition
// where a producer emits faster than a consumer can process.
//
// Overview of the problem
// -----------------------
// Kotlin Flow is cold and sequential by default: the collector suspends while
// it processes an item, and the emitter waits for that suspension to complete
// before emitting the next item. This is safe but limits throughput when
// emission and consumption have different natural rates. The four operators
// below each solve a different variant of this problem.
//
//   buffer()      – decouple producer from consumer via a channel; don't drop
//   conflate()    – only process the latest; skip stale intermediate values
//   flatMapLatest – cancel any in-flight inner flow when a new upstream value
//                   arrives; always process the most recent request
//   debounce()    – suppress rapid-fire emissions; emit only after a quiet gap
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// 1. buffer()
//
// Scenario: sensor readings arrive every 50 ms, but each reading takes 200 ms
// to persist to disk. Without buffer(), the producer is throttled to the
// consumer's rate and you lose real-time fidelity. With buffer(), the producer
// keeps emitting into a channel and the consumer drains it at its own pace.
// No readings are dropped; the channel absorbs the burst.
//
// When to use: when you need all items processed eventually and can tolerate
// growing end-to-end latency during bursts (e.g. write-through to a database,
// file export, analytics ingestion).
// ---------------------------------------------------------------------------

/**
 * Simulates a sensor that emits readings every 50 ms.
 */
private fun sensorReadings(count: Int): Flow<Int> = flow {
    repeat(count) { i ->
        delay(50)
        println("[buffer  | producer] Emitting reading $i  at ${System.currentTimeMillis() % 10_000}ms")
        emit(i)
    }
}

/**
 * Demonstrates [buffer]: the producer emits at 50 ms/item while the consumer
 * processes each item in 200 ms. The buffer channel (capacity = 10) absorbs
 * the burst so the producer is never blocked waiting for the consumer.
 *
 * All items are collected; end-to-end latency grows but nothing is lost.
 */
suspend fun demoBuffer() {
    println("\n=== buffer(): producer faster than consumer — keep all items ===")
    val start = System.currentTimeMillis()

    val collected = sensorReadings(6)
        .buffer(capacity = 10)                // channel between producer and consumer
        .onEach { reading ->
            delay(200)                         // slow consumer (e.g. disk write)
            println("[buffer  | consumer] Processed reading $reading after ${System.currentTimeMillis() - start}ms")
        }
        .toList()

    println("[buffer  ] Collected ${collected.size} readings. Total time: ${System.currentTimeMillis() - start}ms")
    println("[buffer  ] All items received: ${collected == (0 until 6).toList()}")
}

// ---------------------------------------------------------------------------
// 2. conflate()
//
// Scenario: a GPS module publishes location coordinates every 50 ms. The map
// renderer takes 200 ms per frame. Rendering every location would queue up
// stale frames; instead we want to always render the *latest* known position.
// conflate() drops intermediate values that the consumer has not yet started
// processing, keeping only the most recent one.
//
// When to use: live telemetry, sensor streams, progress updates — where
// showing the latest value is more important than showing every value.
// ---------------------------------------------------------------------------

/**
 * Simulates a GPS module emitting coordinates (represented as integers here)
 * every 50 ms.
 */
private fun gpsCoordinates(count: Int): Flow<Int> = flow {
    repeat(count) { i ->
        delay(50)
        println("[conflate | producer] GPS update $i  at ${System.currentTimeMillis() % 10_000}ms")
        emit(i)
    }
}

/**
 * Demonstrates [conflate]: intermediate GPS updates are dropped while the
 * renderer is busy. The renderer always paints the most recently received
 * coordinate, skipping stale intermediate positions.
 */
suspend fun demoConflate() {
    println("\n=== conflate(): live location updates — only process the latest ===")
    val start = System.currentTimeMillis()

    val rendered = mutableListOf<Int>()
    gpsCoordinates(8)
        .conflate()                            // drop intermediates when consumer is busy
        .collect { coordinate ->
            delay(200)                         // slow renderer (e.g. map tile update)
            rendered += coordinate
            println("[conflate | consumer] Rendered coordinate $coordinate at ${System.currentTimeMillis() - start}ms")
        }

    println("[conflate ] Rendered ${rendered.size}/8 coordinates (intermediates were skipped): $rendered")
}

// ---------------------------------------------------------------------------
// 3. flatMapLatest()
//
// Scenario: a search bar emits a new query string every time the user types.
// Each query triggers a network search. If the user types quickly, we do not
// want to show results for a stale query that arrived before the latest one.
// flatMapLatest() cancels the in-flight inner flow for query N the moment
// query N+1 arrives, then starts a fresh inner flow for N+1.
//
// When to use: any "latest wins" fan-out — live search, autocomplete, reactive
// filtering, real-time previews.
// ---------------------------------------------------------------------------

/**
 * Simulates a network search that returns results after a variable delay.
 * In a real app this would be a Retrofit call or a database query.
 */
@OptIn(ExperimentalCoroutinesApi::class)
private fun searchApi(query: String): Flow<String> = flow {
    println("[flatMapLatest | inner] Starting search for \"$query\"")
    delay(300)                                 // simulated network latency
    println("[flatMapLatest | inner] ✓ Search for \"$query\" completed")
    emit("Results for \"$query\"")
}

/**
 * Demonstrates [flatMapLatest]: rapid keystrokes cancel in-flight searches
 * so only the final query produces results.
 *
 * The user types k → ko → kot → kotl → kotli → kotlin in quick succession.
 * Only the last query ("kotlin") survives long enough to complete.
 */
@OptIn(ExperimentalCoroutinesApi::class)
suspend fun demoFlatMapLatest() {
    println("\n=== flatMapLatest(): live search — cancel stale in-flight requests ===")

    // Simulate fast keystrokes: each arrives 100 ms after the previous one,
    // well below the 300 ms search latency, so every intermediate query is
    // cancelled.
    val keystrokes = flow {
        listOf("k", "ko", "kot", "kotl", "kotli", "kotlin").forEach { query ->
            emit(query)
            delay(100)                         // user types at ~100 ms per character
        }
    }

    keystrokes
        .flatMapLatest { query -> searchApi(query) }
        .collect { result ->
            println("[flatMapLatest | result] $result")
        }
}

// ---------------------------------------------------------------------------
// 4. debounce()
//
// Scenario: a search input field emits a new string on every keystroke. We
// do not want to fire a network request on every character change; we want to
// wait until the user pauses for 300 ms before treating the accumulated input
// as a final query. debounce() suppresses all emissions that are followed by
// another emission within the timeout window.
//
// When to use: text input, form validation, scroll position changes, any
// event stream where rapid successive values should be treated as a single
// terminal value.
// ---------------------------------------------------------------------------

/**
 * Simulates a search text field emitting a character on each keystroke.
 * Keystrokes within a word arrive 80 ms apart; a 400 ms pause separates the
 * two search terms so both survive the debounce window.
 */
@OptIn(FlowPreview::class)
suspend fun demoDebounce() {
    println("\n=== debounce(): suppress rapid keystrokes, emit after quiet gap ===")

    val typingSimulator = flow {
        // First word: fast keystrokes (80 ms apart — below 300 ms debounce)
        listOf("r", "re", "ret", "retr", "retro").forEach { partial ->
            emit(partial)
            delay(80)
        }
        // Pause: user stops typing for 400 ms — this triggers the debounce
        delay(400)
        // Second word: fast keystrokes again
        listOf("k", "ko", "kot", "kotl", "kotlin").forEach { partial ->
            emit(partial)
            delay(80)
        }
        delay(400)                             // final pause to flush the last value
    }

    typingSimulator
        .debounce(300)                         // emit only after 300 ms of silence
        .map { query -> query.uppercase() }   // transform for illustration
        .collect { finalQuery ->
            println("[debounce | query] Firing search for: \"$finalQuery\"")
        }

    println("[debounce ] Only 2 search requests were fired despite many keystrokes")
}

// ---------------------------------------------------------------------------
// Combined demo: debounce + flatMapLatest (production search pipeline)
//
// In a real Android search screen you typically chain debounce() and
// flatMapLatest() together: debounce() collapses rapid keystrokes into a
// single emission and flatMapLatest() ensures that if two searches somehow
// race, only the latest result is shown.
// ---------------------------------------------------------------------------

/**
 * Production-grade search pipeline combining [debounce] and [flatMapLatest].
 *
 * @param queries upstream flow of raw keystrokes from a UI text field.
 * @return flow of search results, deduplicated and cancellation-safe.
 */
@OptIn(FlowPreview::class, ExperimentalCoroutinesApi::class)
fun liveSearchPipeline(queries: Flow<String>): Flow<String> =
    queries
        .debounce(300)                         // wait for user to stop typing
        .flatMapLatest { query ->              // cancel any in-flight search
            if (query.isBlank()) flowOf("") else searchApi(query)
        }

// ---------------------------------------------------------------------------
// main – runs all demos sequentially
// ---------------------------------------------------------------------------

fun main() = runBlocking {
    demoBuffer()
    demoConflate()
    demoFlatMapLatest()
    demoDebounce()

    println("\n=== Production search pipeline (debounce + flatMapLatest) ===")
    val userInput = flow {
        listOf("a", "an", "and", "andr", "andro", "androi", "android").forEach {
            emit(it)
            delay(90)
        }
        delay(400)
    }
    liveSearchPipeline(userInput).collect { result ->
        println("[pipeline] $result")
    }

    println("\nAll backpressure demos complete.")
}
