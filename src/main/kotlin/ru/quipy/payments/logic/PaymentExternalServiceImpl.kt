package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import kotlinx.coroutines.future.await
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.withTimeoutOrNull
import ru.quipy.common.utils.SlidingWindowRateLimiter
import java.io.IOException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpConnectTimeoutException
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.time.Duration
import java.util.UUID

class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentEventStore: PaymentEventStore,
    private val processUri: String,
    private val metrics: PaymentExternalMetrics,
    private val timeoutPolicy: PaymentTimeoutPolicy,
    private val client: HttpClient,
    private val mapper: ObjectMapper,
) : PaymentExternalSystemAdapter {
    private val rateLimiter = SlidingWindowRateLimiter(properties.rateLimitPerSec.toLong(), Duration.ofSeconds(1))
    private val concurrentRequests = Semaphore(properties.parallelRequests)
    private val minimumProviderMillis = properties.averageProcessingTime.toMillis().coerceIn(1, timeoutPolicy.serverMillis)

    override suspend fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        val latestStart = timeoutPolicy.latestStart(deadline, minimumProviderMillis)
        for (attempt in 0 until timeoutPolicy.maxAttempts) {
            if (attempt > 0 && now() >= latestStart) return
            val startedAt = if (attempt == 0) paymentStartedAt else now()
            if (!performAttempt(paymentId, amount, startedAt, deadline, latestStart, attempt > 0)) return
        }
    }

    private suspend fun performAttempt(
        paymentId: UUID,
        amount: Int,
        startedAt: Long,
        deadline: Long,
        latestStart: Long,
        isRetry: Boolean,
    ): Boolean {
        val transactionId = UUID.randomUUID()
        val submittedAt = now()
        paymentEventStore.update(paymentId) {
            it.logSubmission(
                submittedAt < latestStart,
                transactionId,
                submittedAt,
                Duration.ofMillis((submittedAt - startedAt).coerceAtLeast(0)),
            )
        }

        val response = try {
            callProvider(paymentId, transactionId, amount, deadline, latestStart, isRetry)
        } catch (e: IOException) {
            metrics.responseReceived(false)
            val reason = when (e) {
                is HttpConnectTimeoutException -> "Connection timeout before sending payment."
                is HttpTimeoutException -> "Request timeout; payment result unknown."
                else -> "Payment HTTP error: ${e.javaClass.simpleName}."
            }
            logProcessing(paymentId, transactionId, false, reason)
            return e is HttpConnectTimeoutException
        }

        if (response == null) {
            logProcessing(paymentId, transactionId, false, "deadline_exceeded")
            return false
        }

        val body = response.body
        metrics.responseReceived(body.result)
        logProcessing(paymentId, transactionId, body.result, body.message)
        return response.isTimeout || (!body.result && body.message == "Temporary error")
    }

    private suspend fun logProcessing(paymentId: UUID, transactionId: UUID, success: Boolean, reason: String?) {
        val processedAt = now()
        paymentEventStore.recordResult(paymentId) {
            it.logProcessing(success, processedAt, transactionId, reason)
        }
    }

    private suspend fun callProvider(
        paymentId: UUID,
        transactionId: UUID,
        amount: Int,
        deadline: Long,
        latestStart: Long,
        isRetry: Boolean,
    ): PaymentProviderResponse? {
        val semaphoreWait = metrics.startSemaphoreWait()
        var acquired = false
        try {
            withTimeoutOrNull(latestStart - now()) {
                concurrentRequests.acquire()
                acquired = true
            } ?: return null
            metrics.recordSemaphoreAcquired(semaphoreWait)

            if (!rateLimiter.tryTickBefore(latestStart)) return null
            val callMillis = timeoutPolicy.callBudget(deadline, now())
            val providerMillis = callMillis - timeoutPolicy.responseReserveMillis
            if (providerMillis < minimumProviderMillis) return null
            val timeout = Duration.ofMillis(providerMillis)
            val request = HttpRequest.newBuilder()
                .uri(URI.create("$processUri&transactionId=$transactionId&paymentId=$paymentId&amount=$amount&timeout=$timeout"))
                .timeout(Duration.ofMillis(callMillis))
                .POST(HttpRequest.BodyPublishers.noBody())
                .build()

            return send(request, paymentId, transactionId, isRetry, callMillis)
        } finally {
            if (acquired) concurrentRequests.release()
        }
    }

    private suspend fun send(
        request: HttpRequest,
        paymentId: UUID,
        transactionId: UUID,
        isRetry: Boolean,
        callMillis: Long,
    ): PaymentProviderResponse {
        metrics.startHttpAttempt(isRetry)
        var outcome = "error"
        try {
            val response = withTimeoutOrNull(callMillis) {
                client.sendAsync(request, HttpResponse.BodyHandlers.ofByteArray()).await()
            } ?: throw HttpTimeoutException("Payment response timeout")
            metrics.recordHttpVersion(response.version())
            val body = mapper.readValue(response.body(), ExternalSysResponse::class.java)
            if (body.paymentId != paymentId.toString() || body.transactionId != transactionId.toString()) {
                throw IOException("Unmatched payment response")
            }
            if (response.statusCode() !in 200..299 && body.result) {
                throw IOException("Inconsistent payment response")
            }

            val providerResponse = PaymentProviderResponse(body, response.statusCode())
            outcome = when {
                providerResponse.isTimeout -> "provider_timeout"
                body.result -> "success"
                else -> "failure"
            }
            return providerResponse
        } catch (e: HttpTimeoutException) {
            outcome = "client_timeout"
            throw e
        } finally {
            metrics.finishHttpAttempt(outcome, isRetry)
        }
    }

    private fun now() = System.currentTimeMillis()
}
