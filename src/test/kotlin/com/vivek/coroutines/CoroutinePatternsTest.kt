package com.vivek.coroutines

import app.cash.turbine.test
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.test.runTest
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

@OptIn(ExperimentalCoroutinesApi::class)
class CoroutinePatternsTest {

    @Test
    fun `mutex ledger prevents concurrent double spend`() = runTest {
        val ledger = MutexBalanceLedger(100.0)
        val results = (1..10).map {
            async(Dispatchers.Default) {
                ledger.debitIfSufficient(30.0)
            }
        }.awaitAll()

        assertEquals(3, results.count { it })
        assertEquals(10.0, ledger.balance.value, 0.001)
    }

    @Test
    fun `debouncedLatestSearch cancels stale queries and emits latest`() = runTest {
        val query = MutableStateFlow("")
        val stream = query.debouncedLatestSearch(100L) { term ->
            flow {
                delay(50L)
                emit("result:$term")
            }
        }

        stream.test {
            query.value = "k"
            query.value = "ko"
            query.value = "kotlin"
            testScheduler.advanceTimeBy(200L)
            assertEquals("result:kotlin", awaitItem())
            cancelAndIgnoreRemainingEvents()
        }
    }

    @Test
    fun `SupervisorJob isolates sibling failures`() = runTest {
        val (first, second) = runIsolatedWorkers(
            first = { "healthy" },
            secondFailing = { error("boom") },
        )
        assertTrue(first.isSuccess)
        assertEquals("healthy", first.getOrNull())
        assertFalse(second.isSuccess)
    }
}
