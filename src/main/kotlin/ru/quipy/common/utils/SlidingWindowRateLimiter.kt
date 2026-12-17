package ru.quipy.common.utils

import kotlinx.coroutines.delay
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull
import java.time.Duration
import java.util.ArrayDeque
import kotlin.time.Duration.Companion.nanoseconds

internal class SlidingWindowRateLimiter(
    private val rate: Long,
    window: Duration,
) {
    init {
        require(rate > 0) { "Rate must be positive" }
        require(!window.isNegative && !window.isZero) { "Window must be positive" }
    }

    private val windowNanos = window.toNanos()
    private val mutex = Mutex()
    private val permits = ArrayDeque<Long>()

    suspend fun tryTickBefore(deadline: Long): Boolean =
        withTimeoutOrNull(deadline - System.currentTimeMillis()) {
            mutex.withLock {
                val full = permits.size.toLong() == rate
                if (full) {
                    val remaining = windowNanos - (System.nanoTime() - permits.first)
                    if (remaining > 0) delay(remaining.nanoseconds)
                }
                if (System.currentTimeMillis() >= deadline) return@withLock false
                if (full) permits.removeFirst()
                permits.addLast(System.nanoTime())
                true
            }
        } ?: false
}
