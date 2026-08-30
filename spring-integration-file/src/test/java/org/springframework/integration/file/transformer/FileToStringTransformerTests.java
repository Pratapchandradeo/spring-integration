/*
 * Copyright 2002-present the original author or authors.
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

package org.springframework.integration.file.transformer;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.integration.support.MessageBuilder;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHeaders;
import org.springframework.util.MimeTypeUtils;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author Alex Peters
 * @author Artem Bilan
 * @author Pratap Chandra Deo
 */
public class FileToStringTransformerTests extends
		AbstractFilePayloadTransformerTests<FileToStringTransformer> {

	@BeforeEach
	public void setUp() {
		this.transformer = new FileToStringTransformer();
		this.transformer.setCharset(DEFAULT_ENCODING);
		this.transformer.setBeanFactory(TEST_INTEGRATION_CONTEXT);
	}

	@Test
	public void transform_withFilePayload_convertedToString() {
		Message<?> result = transformer.transform(message);
		assertThat(result).isNotNull();
		assertThat(result.getPayload())
				.isInstanceOf(String.class)
				.isEqualTo(SAMPLE_CONTENT);
	}

	@Test
	public void transform_withWrongEncoding_notMatching() {
		transformer.setCharset("ISO-8859-1");
		Message<?> result = transformer.transform(message);
		assertThat(result).isNotNull();
		assertThat(result.getPayload())
				.isInstanceOf(String.class)
				.isNotEqualTo(SAMPLE_CONTENT);
	}

	@Test
	public void transform_withDefaultContentType() {
		Message<?> result = transformer.transform(message);
		assertThat(result.getHeaders().get(MessageHeaders.CONTENT_TYPE))
				.isEqualTo(MimeTypeUtils.TEXT_PLAIN_VALUE);
	}

	@Test
	public void transform_preservesInboundContentType() {
		this.message = MessageBuilder.fromMessage(this.message)
				.setHeader(MessageHeaders.CONTENT_TYPE, "text/xml")
				.build();
		Message<?> result = transformer.transform(message);
		assertThat(result.getHeaders().get(MessageHeaders.CONTENT_TYPE)).isEqualTo("text/xml");
	}

	@Test
	public void transform_userContentTypeOverridesInbound() {
		transformer.setContentType("text/csv");
		this.message = MessageBuilder.fromMessage(this.message)
				.setHeader(MessageHeaders.CONTENT_TYPE, "text/xml")
				.build();
		Message<?> result = transformer.transform(message);
		assertThat(result.getHeaders().get(MessageHeaders.CONTENT_TYPE)).isEqualTo("text/csv");
	}

	@Test
	public void transform_emptyContentTypeSuppressesDefault() {
		transformer.setContentType("");
		Message<?> result = transformer.transform(message);
		assertThat(result.getHeaders().containsKey(MessageHeaders.CONTENT_TYPE)).isFalse();
	}

	@Test
	public void transform_emptyContentTypeDoesNotRemoveInbound() {
		transformer.setContentType("");
		this.message = MessageBuilder.fromMessage(this.message)
				.setHeader(MessageHeaders.CONTENT_TYPE, "text/xml")
				.build();
		Message<?> result = transformer.transform(message);
		assertThat(result.getHeaders().get(MessageHeaders.CONTENT_TYPE)).isEqualTo("text/xml");
	}

	@Test
	public void transform_nullContentTypeRestoresDefault() {
		transformer.setContentType("text/csv");
		transformer.setContentType(null);
		Message<?> result = transformer.transform(message);
		assertThat(result.getHeaders().get(MessageHeaders.CONTENT_TYPE))
				.isEqualTo(MimeTypeUtils.TEXT_PLAIN_VALUE);
	}

}
