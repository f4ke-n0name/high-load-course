package ru.quipy.payments.logic

import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import jakarta.annotation.PreDestroy
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import java.util.UUID
import kotlin.math.ceil

@Service
class OrderPayer(
    private val paymentEventStore: PaymentEventStore,
    private val paymentService: PaymentService,
    private val meterRegistry: MeterRegistry,
    @Value("\${payment.admission.target-rps}") targetRps: Int,
    @Value("\${payment.admission.processing-time-ms}") processingTimeMillis: Long,
    @Value("\${payment.admission.headroom-ms}") headroomMillis: Long,
    @Value("\${payment.admission.max-pending:0}") maxPendingOverride: Int,
) {
    private val logger = LoggerFactory.getLogger(javaClass)
    private val maxPending = run {
        require(targetRps > 0) { "Payment admission target RPS must be positive" }
        require(processingTimeMillis > 0) { "Payment admission processing time must be positive" }
        require(headroomMillis >= 0) { "Payment admission headroom must be non-negative" }
        require(maxPendingOverride >= 0) { "Payment admission limit override must be non-negative" }
        if (maxPendingOverride > 0) return@run maxPendingOverride
        val limit = ceil(targetRps * (processingTimeMillis.toDouble() + headroomMillis) / 1_000)
        require(limit <= Int.MAX_VALUE) { "Calculated payment admission limit is too large" }
        limit.toInt()
    }
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val pending = Semaphore(maxPending)

    private val admissionWait = meterRegistry.timer("payments.admission.wait")
    private val admissionAccepted = meterRegistry.counter("payments.admission.accepted")
    private val admissionStarted = meterRegistry.counter("payments.admission.started")
    private val admissionRejected = meterRegistry.counter("payments.admission.rejected")
    private val processingErrors = meterRegistry.counter("payments.processing.errors")

    init {
        Gauge.builder("payments.admission.pending", pending) {
            (maxPending - it.availablePermits).toDouble()
        }.register(meterRegistry)
        Gauge.builder("payments.admission.queue.capacity") { maxPending.toDouble() }.register(meterRegistry)
    }

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long? {
        val createdAt = System.currentTimeMillis()
        val admissionSample = Timer.start(meterRegistry)
        try {
            if (deadline <= createdAt || !pending.tryAcquire()) {
                admissionRejected.increment()
                return null
            }

            scope.launch {
                admissionStarted.increment()
                try {
                    paymentEventStore.create(paymentId, orderId, amount)
                    paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline)
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    processingErrors.increment()
                    logger.error("Payment processing failed: payment={}", paymentId, e)
                }
            }.invokeOnCompletion { pending.release() }

            admissionAccepted.increment()
            return createdAt
        } finally {
            admissionSample.stop(admissionWait)
        }
    }

    fun retryAfterMillis() = 100L

    @PreDestroy
    fun shutdown() = scope.cancel()
}
