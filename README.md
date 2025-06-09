# Kotlin Coroutines & Flow Mastery

Runnable patterns and Turbine/Coroutines unit tests covering production concurrency scenarios:

- `MutexBalanceLedger`: Prevents race-condition double spends across concurrent coroutines.
- `FlowEventBus`: Replay-0 `MutableSharedFlow` with bounded buffer (`DROP_OLDEST`).
- `debouncedLatestSearch`: `debounce` + `flatMapLatest` cancellation of superseded searches.
- `runIsolatedWorkers`: `SupervisorJob` child failure isolation.

```bash
./gradlew test
```
