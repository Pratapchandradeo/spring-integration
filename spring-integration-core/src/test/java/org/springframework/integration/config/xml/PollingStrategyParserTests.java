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

package org.springframework.integration.config.xml;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.parsing.BeanDefinitionParsingException;
import org.springframework.context.support.ClassPathXmlApplicationContext;
import org.springframework.integration.scheduling.ActiveIdlePollingStrategy;
import org.springframework.integration.scheduling.PollerMetadata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

/**
 * @author Pratap Chandra Deo
 *
 * @since 7.2
 */
public class PollingStrategyParserTests {

	@Test
	public void pollerWithPollingStrategy() {
		ClassPathXmlApplicationContext context = new ClassPathXmlApplicationContext(
				"pollerWithPollingStrategy.xml", getClass());
		PollerMetadata metadata = context.getBean("poller", PollerMetadata.class);
		assertThat(metadata.getPollingStrategy()).isInstanceOf(ActiveIdlePollingStrategy.class);
		assertThat(metadata.getTrigger()).isNull();
		assertThat(metadata.getMaxMessagesPerPoll()).isEqualTo(1);
		context.close();
	}

	@Test
	public void pollerWithPollingStrategyAndFixedDelay() {
		assertThatExceptionOfType(BeanDefinitionParsingException.class)
				.isThrownBy(() ->
						new ClassPathXmlApplicationContext("pollerWithPollingStrategyAndFixedDelay.xml", getClass()))
				.withMessageContaining("more than one schedule configuration");
	}

	@Test
	public void pollerWithPollingStrategyAndTrigger() {
		assertThatExceptionOfType(BeanDefinitionParsingException.class)
				.isThrownBy(() ->
						new ClassPathXmlApplicationContext("pollerWithPollingStrategyAndTrigger.xml", getClass()))
				.withMessageContaining("more than one schedule configuration");
	}

}
