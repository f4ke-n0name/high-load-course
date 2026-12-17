package ru.quipy.payments.logic

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.withContext
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component
import ru.quipy.core.EventSourcingService
import ru.quipy.domain.Event
import ru.quipy.payments.api.PaymentAggregate
import java.util.UUID

@Component
@OptIn(ExperimentalCoroutinesApi::class)
class PaymentEventStore(
    private val service: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    @Value("\${payment.persistence.parallelism}") parallelism: Int,
) {
    private val resultParallelism = parallelism / 8
    private val submissionDispatcher = Dispatchers.IO.limitedParallelism(parallelism - resultParallelism)
    private val resultDispatcher = if (resultParallelism == 0) submissionDispatcher
    else Dispatchers.IO.limitedParallelism(resultParallelism)

    suspend fun create(paymentId: UUID, orderId: UUID, amount: Int) = withContext(submissionDispatcher) {
        service.create { it.create(paymentId, orderId, amount) }
    }

    suspend fun update(paymentId: UUID, command: (PaymentAggregateState) -> Event<PaymentAggregate>) =
        withContext(submissionDispatcher) { service.update(paymentId, command = command) }

    suspend fun recordResult(paymentId: UUID, command: (PaymentAggregateState) -> Event<PaymentAggregate>) =
        withContext(resultDispatcher) { service.update(paymentId, command = command) }
}
