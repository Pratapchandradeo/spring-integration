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

import org.springframework.util.FileCopyUtils;
import org.springframework.util.MimeTypeUtils;

/**
 * A payload transformer that copies a File's contents to a byte array.
 * <p>Starting with version 7.2, this transformer sets the {@code content-type}
 * header to {@code application/octet-stream} when the inbound message does not
 * already have that header and the user has not configured a value via
 * {@link #setContentType(String)}.
 *
 * @author Mark Fisher
 * @author Pratap Chandra Deo
 */
public class FileToByteArrayTransformer extends AbstractFilePayloadTransformer<byte[]> {

	/**
	 * Create an instance that defaults the {@code content-type} header to {@code application/octet-stream}.
	 */
	public FileToByteArrayTransformer() {
		super(MimeTypeUtils.APPLICATION_OCTET_STREAM_VALUE);
	}

	@Override
	protected final byte[] transformFile(File file) throws IOException {
		return FileCopyUtils.copyToByteArray(file);
	}

}
