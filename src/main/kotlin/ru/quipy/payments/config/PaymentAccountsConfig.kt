package ru.quipy.payments.config

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.asExecutor
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import ru.quipy.payments.logic.*
import java.net.URI
import java.net.URLEncoder
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.charset.StandardCharsets.UTF_8
import java.time.Duration


@Configuration
class PaymentAccountsConfig {
    companion object {
        private val mapper = ObjectMapper().registerKotlinModule().registerModules(JavaTimeModule())
    }

    @Value("\${payment.hostPort}")
    lateinit var paymentProviderHostPort: String

    @Value("\${payment.service-name}")
    lateinit var serviceName: String

    @Value("\${payment.token}")
    lateinit var token: String

    @Value("#{'\${payment.accounts}'.split(',')}")
    lateinit var allowedAccounts: List<String>

    @Value("\${payment.provider.server-timeout-ms:1150}")
    var serverTimeoutMillis: Long = 0

    @Value("\${payment.provider.call-timeout-ms:1450}")
    var callTimeoutMillis: Long = 0

    @Bean
    fun paymentHttpClient(): HttpClient = HttpClient.newBuilder()
        .version(HttpClient.Version.HTTP_2)
        .executor(Dispatchers.Default.asExecutor())
        .connectTimeout(Duration.ofSeconds(2))
        .build()

    @Bean
    fun accountAdapters(
        paymentEventStore: PaymentEventStore,
        meterRegistry: MeterRegistry,
        paymentHttpClient: HttpClient,
    ): List<PaymentExternalSystemAdapter> {
        val timeoutPolicy = PaymentTimeoutPolicy(serverTimeoutMillis, callTimeoutMillis)
        val provider = "http://$paymentProviderHostPort/external"
        val credentials = "serviceName=${encode(serviceName)}&token=${encode(token)}"
        val request = HttpRequest.newBuilder()
            .uri(URI.create("$provider/accounts?$credentials"))
            .timeout(Duration.ofSeconds(10))
            .GET()
            .build()

        val resp = paymentHttpClient.send(request, HttpResponse.BodyHandlers.ofString())
        check(resp.statusCode() in 200..299) { "Payment account lookup failed: HTTP ${resp.statusCode()}" }

        println("\nPayment accounts list:")
        return mapper.readValue<List<PaymentAccountProperties>>(
            resp.body(),
            mapper.typeFactory.constructCollectionType(List::class.java, PaymentAccountProperties::class.java)
        )
            .filter { it.accountName in allowedAccounts }
            .also { accounts ->
                require(accounts.isNotEmpty()) { "No matching payment accounts: $allowedAccounts" }
            }
            .map { it.copy(enabled = true) }
            .onEach(::println)
            .map {
                PaymentExternalSystemAdapterImpl(
                    it,
                    paymentEventStore,
                    "$provider/process?$credentials&accountName=${encode(it.accountName)}",
                    PaymentExternalMetrics(
                        serviceName,
                        it.accountName,
                        it.parallelRequests,
                        meterRegistry,
                    ),
                    timeoutPolicy,
                    paymentHttpClient,
                    mapper,
                )
            }
    }

    private fun encode(value: String) = URLEncoder.encode(value, UTF_8)
}
