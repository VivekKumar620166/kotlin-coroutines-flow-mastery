package com.vivek.coroutines

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking

// ---------------------------------------------------------------------------
// StateFlowVsSharedFlowDemo.kt
//
// Demonstrates the two most important hot flow types in Kotlin and shows how
// to use them together in a ViewModel-style architecture.
//
// Hot vs Cold flows — a one-line summary
// ---------------------------------------
// Cold flows (flow { emit(…) }) start producing values only when a collector
// subscribes. Each new collector gets its own independent execution. They
// complete when the builder block returns.
//
// Hot flows (StateFlow, SharedFlow) exist and potentially emit regardless of
// whether anyone is listening. Multiple collectors share the same upstream.
// They are backed by coroutines that run on a scope, not on individual
// collectors. This is why they are right for UI: the ViewModel's data is
// produced once and shared across config changes, not restarted per observer.
//
// When to use each
// ----------------
// StateFlow  – current state: "what is the screen showing right now?"
//              Replays the latest value to new subscribers. New collectors
//              always see a value immediately (the initial state). Equality-
//              checked: same value emitted consecutively is not re-broadcast.
//
// SharedFlow – events: "something happened; react exactly once."
//              No initial value. With replay=0 each event is delivered only
//              to collectors active at the moment of emission. A new collector
//              that subscribes after an event was emitted does NOT see it —
//              preventing duplicate side-effects on recomposition.
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Data model
// ---------------------------------------------------------------------------

/**
 * Represents the full UI state of an example screen.
 *
 * This is what a [StateFlow] should carry: a snapshot of "what the UI should
 * look like right now". The UI reconstructs itself entirely from this object;
 * there is no mutation of individual view properties.
 */
data class ProductUiState(
    val isLoading: Boolean = false,
    val products: List<String> = emptyList(),
    val errorMessage: String? = null,
)

/**
 * One-shot side-effects emitted by the ViewModel.
 *
 * These are events that happen *once* and should not be replayed:
 * - Navigation events should not re-fire on recomposition.
 * - Snackbar messages should not reappear when the user rotates the device.
 * - Analytics pings should not be duplicated.
 *
 * Using a sealed class as the event type gives exhaustive `when` expressions
 * in the UI layer.
 */
sealed class ProductSideEffect {
    /** Navigate to the product detail screen. */
    data class NavigateTo(val route: String) : ProductSideEffect()

    /** Show a transient snackbar message. */
    data class ShowSnackbar(val message: String) : ProductSideEffect()

    /** Trigger analytics logging. */
    data class LogAnalytics(val event: String) : ProductSideEffect()
}

// ---------------------------------------------------------------------------
// ViewModel-style class
// ---------------------------------------------------------------------------

/**
 * Simulates an Android ViewModel that manages a product list screen.
 *
 * Key design decisions:
 *
 * 1. [_uiState] is a [MutableStateFlow] — it always holds a value (the
 *    current screen state) and replays it to any new collector. The UI reads
 *    [uiState] and renders whatever it says.
 *
 * 2. [_sideEffects] is a [MutableSharedFlow] with `replay = 0` and
 *    `extraBufferCapacity = 1`. The replay=0 means a new collector does NOT
 *    receive events that were emitted before it subscribed — no duplicate
 *    navigation or snackbar when Compose recomposes. The extraBufferCapacity=1
 *    prevents `emit` from suspending if the collector is briefly busy.
 *
 * 3. The scope is backed by [SupervisorJob] so that one failed coroutine
 *    does not tear down the whole ViewModel.
 */
class ProductViewModel {

    // The scope lives as long as the ViewModel. In a real Android ViewModel
    // you would use the built-in `viewModelScope`.
    private val viewModelScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)

    // -----------------------------------------------------------------------
    // StateFlow: UI state
    //
    // Mutable backing field is private; the read-only StateFlow<ProductUiState>
    // is exposed to the UI. This is the standard "encapsulation" pattern:
    // only the ViewModel mutates state; observers are read-only.
    // -----------------------------------------------------------------------

    private val _uiState = MutableStateFlow(ProductUiState())

    /**
     * The current [ProductUiState]. Collectors always receive the latest
     * state immediately upon subscription (replay = 1 by definition for
     * StateFlow). Equality-checked: emitting the same state object twice
     * does not cause a re-emission.
     */
    val uiState: StateFlow<ProductUiState> = _uiState.asStateFlow()

    // -----------------------------------------------------------------------
    // SharedFlow: one-shot side effects
    //
    // replay = 0            → no buffered event is replayed to late subscribers
    // extraBufferCapacity=1 → emit() does not suspend if the UI is briefly busy
    //
    // This combination is the idiomatic pattern for navigation/snackbar events
    // in Compose: an event emitted during one composition is not re-delivered
    // when the composition is recreated (e.g. screen rotation, back-stack pop).
    // -----------------------------------------------------------------------

    private val _sideEffects = MutableSharedFlow<ProductSideEffect>(
        replay = 0,
        extraBufferCapacity = 1,
    )

    /**
     * One-shot side effects. Subscribe in the UI layer. Because [replay] is
     * 0, a collector that starts after an event was emitted will NOT receive
     * that event — preventing duplicate navigation or repeated snackbars on
     * recomposition.
     */
    val sideEffects: SharedFlow<ProductSideEffect> = _sideEffects.asSharedFlow()

    // -----------------------------------------------------------------------
    // Business logic
    // -----------------------------------------------------------------------

    /**
     * Loads the product list.
     *
     * Sets [uiState] to loading, calls the (simulated) repository, then
     * either updates state with results or emits an error snackbar side
     * effect.
     */
    fun loadProducts() {
        viewModelScope.launch {
            // Show loading indicator
            _uiState.update { it.copy(isLoading = true, errorMessage = null) }

            delay(300) // simulated network call

            // Simulate success: update state with product list
            val products = listOf("Keyboard", "Mouse", "Monitor")
            _uiState.update { it.copy(isLoading = false, products = products) }

            // Emit a one-shot analytics event — not replayed on recomposition
            _sideEffects.emit(ProductSideEffect.LogAnalytics("products_loaded"))
        }
    }

    /**
     * Handles a tap on a product item.
     *
     * Emits a [ProductSideEffect.NavigateTo] event. Because [replay] is 0,
     * if the UI recomposes after this event was emitted (e.g. during a
     * config change), the navigation is NOT re-triggered.
     *
     * @param productName the name of the tapped product.
     */
    fun onProductClicked(productName: String) {
        viewModelScope.launch {
            _sideEffects.emit(
                ProductSideEffect.NavigateTo(route = "detail/$productName"),
            )
        }
    }

    /**
     * Simulates a recoverable error (e.g. 503 from the server).
     *
     * Updates [uiState] with the error message AND emits a snackbar side
     * effect. The state keeps the error so the UI can show a retry button;
     * the snackbar is a one-shot notification.
     */
    fun simulateError() {
        viewModelScope.launch {
            _uiState.update { it.copy(isLoading = false, errorMessage = "Service unavailable") }
            _sideEffects.emit(ProductSideEffect.ShowSnackbar("Failed to load. Tap retry."))
        }
    }

    /** Cancels the scope and all running coroutines (called from onCleared). */
    fun onCleared() {
        viewModelScope.cancel()
        println("[ViewModel] Scope cleared")
    }
}

// ---------------------------------------------------------------------------
// Section: StateFlow replay behaviour
//
// A new collector subscribing to a StateFlow always receives the current
// value immediately. This models "current state" semantics correctly: a
// screen that is first drawn after data was loaded sees the loaded state, not
// a blank loading screen.
// ---------------------------------------------------------------------------

/**
 * Shows that a late [StateFlow] subscriber still gets the latest value.
 */
suspend fun demoStateFlowReplay() {
    println("\n=== StateFlow: late subscriber gets current state immediately ===")
    val state = MutableStateFlow("initial")
    state.value = "updated"
    state.value = "final"

    // This collector subscribes after three emissions. It sees "final"
    // immediately — the current state — not "initial".
    val scope = CoroutineScope(SupervisorJob())
    val received = mutableListOf<String>()
    val job = scope.launch {
        state.collect { value ->
            received += value
            println("[StateFlow | late collector] Received: $value")
            if (received.size == 1) return@collect // just capture the first replay
        }
    }
    delay(50)
    job.cancel()
    scope.cancel()
    println("[StateFlow] Late collector received: $received  (always the current value)")
}

// ---------------------------------------------------------------------------
// Section: SharedFlow replay=0 prevents duplicate events
//
// If you used replay=1 on a SharedFlow (or accidentally used a StateFlow for
// events), a new collector would receive the last event again — causing the
// navigation to fire twice on screen rotation, or the snackbar to reappear.
// replay=0 prevents this.
// ---------------------------------------------------------------------------

/**
 * Demonstrates that [SharedFlow] with `replay=0` does NOT deliver past events
 * to late collectors — preventing duplicate side-effects on recomposition.
 */
suspend fun demoSharedFlowReplayZero() {
    println("\n=== SharedFlow replay=0: late subscriber misses past events ===")
    val events = MutableSharedFlow<String>(replay = 0, extraBufferCapacity = 10)

    // Emit before any subscriber
    events.emit("navigation:detail/1")
    events.emit("snackbar:item saved")

    // Late subscriber (simulates a recomposed Composable)
    val scope = CoroutineScope(SupervisorJob())
    val receivedByLate = mutableListOf<String>()
    scope.launch {
        events.collect { event ->
            receivedByLate += event
            println("[SharedFlow | late collector] Received: $event")
        }
    }

    delay(50)
    // Emit a new event — the late subscriber IS active now and will receive it
    events.emit("analytics:screen_viewed")
    delay(50)

    scope.cancel()
    println("[SharedFlow] Late collector received: $receivedByLate")
    println("[SharedFlow] nav + snackbar events were NOT replayed — no duplicates")
}

// ---------------------------------------------------------------------------
// main – runs all demos sequentially
// ---------------------------------------------------------------------------

fun main() = runBlocking {
    // 1. Full ViewModel lifecycle demo
    println("=== ViewModel-style: StateFlow + SharedFlow ===")
    val viewModel = ProductViewModel()

    // Simulate the UI collecting both flows
    val uiScope = CoroutineScope(SupervisorJob())

    uiScope.launch {
        viewModel.uiState.collect { state ->
            when {
                state.isLoading -> println("[UI | state] Loading…")
                state.errorMessage != null -> println("[UI | state] Error: ${state.errorMessage}")
                state.products.isNotEmpty() -> println("[UI | state] Products: ${state.products}")
                else -> println("[UI | state] Empty state (initial)")
            }
        }
    }

    uiScope.launch {
        viewModel.sideEffects.collect { effect ->
            when (effect) {
                is ProductSideEffect.NavigateTo -> println("[UI | effect] Navigate → ${effect.route}")
                is ProductSideEffect.ShowSnackbar -> println("[UI | effect] Snackbar: ${effect.message}")
                is ProductSideEffect.LogAnalytics -> println("[UI | effect] Analytics: ${effect.event}")
            }
        }
    }

    delay(50) // let collectors register before triggering actions

    viewModel.loadProducts()
    delay(500) // wait for load to complete

    viewModel.onProductClicked("Monitor")
    delay(100)

    viewModel.simulateError()
    delay(100)

    uiScope.cancel()
    viewModel.onCleared()

    // 2. StateFlow replay semantics
    demoStateFlowReplay()

    // 3. SharedFlow replay=0 prevents duplicate events
    demoSharedFlowReplayZero()

    println("\nAll StateFlow vs SharedFlow demos complete.")
}
