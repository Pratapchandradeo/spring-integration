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

package org.springframework.integration.file.config;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.ApplicationContext;
import org.springframework.integration.endpoint.PollingConsumer;
import org.springframework.integration.test.util.TestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author Mark Fisher
 * @author Gary Russell
 * @author Artem Bilan
 * @author Glenn Renfro
 * @author Pratap Chandra Deo
 */
@SpringJUnitConfig
@DirtiesContext
public class FileToStringTransformerParserTests {

	@Autowired
	@Qualifier("transformer")
	PollingConsumer endpoint;

	@Autowired
	ApplicationContext context;

	@Test
	public void checkDeleteFilesValue() {
		assertThat(TestUtils.<Boolean>getPropertyValue(this.endpoint, "handler.transformer.deleteFiles")).isTrue();
	}

	@Test
	public void omittedContentTypeAttributeLeavesUserValueUnset() {
		assertThat(TestUtils.<String>getPropertyValue(this.endpoint, "handler.transformer.contentType")).isNull();
	}

	@Test
	public void emptyContentTypeAttribute() {
		assertThat(TestUtils.<String>getPropertyValue(this.context.getBean("emptyContentTypeTransformer"),
				"handler.transformer.contentType")).isEmpty();
	}

	@Test
	public void overriddenContentTypeAttribute() {
		assertThat(TestUtils.<String>getPropertyValue(this.context.getBean("overriddenContentTypeTransformer"),
				"handler.transformer.contentType")).isEqualTo("text/xml");
	}

	@Test
	public void bytesTransformerOmitsContentTypeAttribute() {
		assertThat(TestUtils.<String>getPropertyValue(this.context.getBean("bytesTransformer"),
				"handler.transformer.contentType")).isNull();
	}

}
