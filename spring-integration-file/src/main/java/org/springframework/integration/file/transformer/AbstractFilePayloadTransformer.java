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

import java.io.File;
import java.io.IOException;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.jspecify.annotations.Nullable;

import org.springframework.beans.BeansException;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.BeanFactoryAware;
import org.springframework.integration.file.FileHeaders;
import org.springframework.integration.support.AbstractIntegrationMessageBuilder;
import org.springframework.integration.support.DefaultMessageBuilderFactory;
import org.springframework.integration.support.MessageBuilderFactory;
import org.springframework.integration.support.utils.IntegrationUtils;
import org.springframework.integration.transformer.Transformer;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHeaders;
import org.springframework.messaging.MessagingException;
import org.springframework.util.Assert;
import org.springframework.util.StringUtils;

/**
 * Base class for transformers that convert a File payload.
 *
 * @param <T> the expected payload type.
 *
 * @author Mark Fisher
 * @author Artem Bilan
 * @author Pratap Chandra Deo
 */
public abstract class AbstractFilePayloadTransformer<T> implements Transformer, BeanFactoryAware {

	protected final Log logger = LogFactory.getLog(getClass()); // NOSONAR - final

	private final String defaultContentType;

	private boolean deleteFiles;

	private volatile @Nullable String contentType;

	private volatile MessageBuilderFactory messageBuilderFactory = new DefaultMessageBuilderFactory();

	private boolean messageBuilderFactorySet;

	@SuppressWarnings("NullAway.Init")
	private volatile BeanFactory beanFactory;

	/**
	 * Create an instance that does not set a default {@code content-type} header.
	 */
	protected AbstractFilePayloadTransformer() {
		this("");
	}

	/**
	 * Create an instance with the given default {@code content-type}.
	 * The default is applied only when the user has not called {@link #setContentType(String)}
	 * and the inbound message has no {@code content-type} header.
	 * @param defaultContentType the default content-type; never {@code null}
	 * @since 7.2
	 */
	protected AbstractFilePayloadTransformer(String defaultContentType) {
		Assert.notNull(defaultContentType, "'defaultContentType' must not be null");
		this.defaultContentType = defaultContentType;
	}

	/**
	 * Specify whether to delete the File after transformation.
	 * Default is {@code false}.
	 * @param deleteFiles true to delete the file.
	 */
	public void setDeleteFiles(boolean deleteFiles) {
		this.deleteFiles = deleteFiles;
	}

	/**
	 * Set the {@code content-type} header value.
	 * A {@code null} value clears the user setting so the transformer default is used again.
	 * An empty string suppresses setting the header.
	 * @param contentType the content type, or {@code null} to restore the default
	 * @since 7.2
	 */
	public void setContentType(@Nullable String contentType) {
		this.contentType = (contentType != null) ? contentType.trim() : null;
	}

	@Override
	public void setBeanFactory(BeanFactory beanFactory) throws BeansException {
		this.beanFactory = beanFactory;
	}

	protected MessageBuilderFactory getMessageBuilderFactory() {
		if (!this.messageBuilderFactorySet) {
			this.messageBuilderFactory = IntegrationUtils.getMessageBuilderFactory(this.beanFactory);
			this.messageBuilderFactorySet = true;
		}
		return this.messageBuilderFactory;
	}

	@Override
	public final Message<?> transform(Message<?> message) {
		try {
			Assert.notNull(message, "Message must not be null");
			Object payload = message.getPayload();
			Assert.notNull(payload, "Message payload must not be null");
			Assert.isInstanceOf(File.class, payload, "Message payload must be of type [java.io.File]");
			File file = (File) payload;
			T result = transformFile(file);
			AbstractIntegrationMessageBuilder<?> builder =
					getMessageBuilderFactory()
							.withPayload(result)
							.copyHeaders(message.getHeaders())
							.setHeaderIfAbsent(FileHeaders.ORIGINAL_FILE, file)
							.setHeaderIfAbsent(FileHeaders.FILENAME, file.getName());
			applyContentType(builder, message.getHeaders());
			Message<?> transformedMessage = builder.build();
			if (this.deleteFiles && !file.delete() && this.logger.isWarnEnabled()) {
				this.logger.warn("failed to delete File '" + file + "'");
			}
			return transformedMessage;
		}
		catch (Exception ex) {
			throw new MessagingException(message, "failed to transform File Message", ex);
		}
	}

	private void applyContentType(AbstractIntegrationMessageBuilder<?> builder, MessageHeaders headers) {
		if (this.contentType != null) {
			if (StringUtils.hasLength(this.contentType)) {
				builder.setHeader(MessageHeaders.CONTENT_TYPE, this.contentType);
			}
			return;
		}
		if (!headers.containsKey(MessageHeaders.CONTENT_TYPE) && StringUtils.hasLength(this.defaultContentType)) {
			builder.setHeader(MessageHeaders.CONTENT_TYPE, this.defaultContentType);
		}
	}

	/**
	 * Subclasses must implement this method to transform the File contents.
	 * @param file The file.
	 * @return The result of the transformation.
	 * @throws IOException Any IOException.
	 */
	protected abstract T transformFile(File file) throws IOException;

}
