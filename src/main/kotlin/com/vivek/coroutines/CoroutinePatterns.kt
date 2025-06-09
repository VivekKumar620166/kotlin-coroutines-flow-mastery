package com.vivek.coroutines

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.FlowPreview
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.debounce
import kotlinx.coroutines.flow.flatMapLatest
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

class FlowEventBus<T> {
    private val _events = MutableSharedFlow<T>(
        replay = 0,
        extraBufferCapacity = 32,
        onBufferOverflow = BufferOverflow.DROP_OLDEST,
    )
    val events = _events.asSharedFlow()

    fun tryEmit(event: T): Boolean = _events.tryEmit(event)
}

class MutexBalanceLedger(initialBalance: Double) {
    private val mutex = Mutex()
    private val _balance = MutableStateFlow(initialBalance)
    val balance: StateFlow<Double> = _balance.asStateFlow()

    suspend fun debitIfSufficient(amount: Double): Boolean = mutex.withLock {
        if (amount <= 0.0 || _balance.value < amount) return@withLock false
        _balance.value -= amount
        true
    }
}

@OptIn(FlowPreview::class, ExperimentalCoroutinesApi::class)
fun <T> Flow<String>.debouncedLatestSearch(
    debounceMs: Long,
    executor: (String) -> Flow<T>,
): Flow<T> = debounce(debounceMs).flatMapLatest(executor)

suspend fun runIsolatedWorkers(
    first: suspend () -> String,
    secondFailing: suspend () -> String,
): Pair<Result<String>, Result<String>> = coroutineScope {
    val supScope = CoroutineScope(SupervisorJob())
    val a = supScope.async { runCatching { first() } }
    val b = supScope.async { runCatching { secondFailing() } }
    a.await() to b.await()
}
