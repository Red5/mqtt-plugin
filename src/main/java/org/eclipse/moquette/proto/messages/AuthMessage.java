/*
 * Copyright (c) 2012-2015 The original author or authors
 * ------------------------------------------------------
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Eclipse Public License v1.0
 * and Apache License v2.0 which accompanies this distribution.
 *
 * The Eclipse Public License is available at
 * http://www.eclipse.org/legal/epl-v10.html
 *
 * The Apache License v2.0 is available at
 * http://www.opensource.org/licenses/apache2.0.php
 *
 * You may elect to redistribute this code under either of these licenses.
 */
package org.eclipse.moquette.proto.messages;

/**
 * MQTT 5.0 AUTH message.
 */
public class AuthMessage extends AbstractMessage {

	public static final byte SUCCESS = 0x00;
	public static final byte CONTINUE_AUTHENTICATION = 0x18;
	public static final byte RE_AUTHENTICATE = 0x19;

	private byte m_reasonCode = SUCCESS;
	private String m_authMethod;
	private byte[] m_authData;
	private String m_reasonString;

	public AuthMessage() {
		m_messageType = AbstractMessage.AUTH;
	}

	public byte getReasonCode() {
		return m_reasonCode;
	}

	public void setReasonCode(byte reasonCode) {
		this.m_reasonCode = reasonCode;
	}

	public String getAuthMethod() {
		return m_authMethod;
	}

	public void setAuthMethod(String authMethod) {
		this.m_authMethod = authMethod;
	}

	public byte[] getAuthData() {
		return m_authData;
	}

	public void setAuthData(byte[] authData) {
		if (authData == null) {
			this.m_authData = null;
			return;
		}
		this.m_authData = new byte[authData.length];
		System.arraycopy(authData, 0, this.m_authData, 0, authData.length);
	}

	public String getReasonString() {
		return m_reasonString;
	}

	public void setReasonString(String reasonString) {
		this.m_reasonString = reasonString;
	}
}
