/*
 * Copyright 2026-present the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.springframework.integration.dsl

import assertk.assertThat
import assertk.assertions.isEqualTo
import assertk.assertions.isNotNull
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.integration.IntegrationMessageHeaderAccessor
import org.springframework.integration.channel.QueueChannel
import org.springframework.integration.config.EnableIntegration
import org.springframework.integration.saga.SagaPropagation
import org.springframework.integration.saga.SagaService
import org.springframework.integration.saga.SagaStatus
import org.springframework.messaging.MessageChannel
import org.springframework.messaging.PollableChannel
import org.springframework.messaging.support.GenericMessage
import org.springframework.test.annotation.DirtiesContext
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig

/**
 * @since 7.2
 */
@SpringJUnitConfig
@DirtiesContext
class KotlinSagaDslTests {

	@Autowired
	@Qualifier("kotlinSagaFlow.input")
	private lateinit var input: MessageChannel

	@Autowired
	@Qualifier("kotlinSagaResult")
	private lateinit var result: PollableChannel

	@Autowired
	private lateinit var sagaService: SagaService

	@Test
	fun kotlinDslStartsAndCompletesSaga() {
		this.input.send(GenericMessage("order"))
		val message = this.result.receive(10_000)
		assertThat(message).isNotNull()
		assertThat(message!!.payload).isEqualTo("ORDER")
		val sagaId = message.headers[IntegrationMessageHeaderAccessor.SAGA_ID] as String
		assertThat(sagaId).isNotNull()
		assertThat(this.sagaService.get(sagaId)!!.status).isEqualTo(SagaStatus.COMPLETED)
	}

	@Configuration
	@EnableIntegration
	class Config {

		@Bean
		fun kotlinSagaResult(): PollableChannel = QueueChannel()

		@Bean
		fun kotlinSagaFlow() =
			integrationFlow {
				saga { propagation(SagaPropagation.REQUIRED) }
				transform<String> { it.uppercase() }
				sagaComplete()
				channel("kotlinSagaResult")
			}

	}

}
