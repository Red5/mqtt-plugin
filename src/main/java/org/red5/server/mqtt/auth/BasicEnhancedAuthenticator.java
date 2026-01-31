/*
 * Copyright (c) 2012-2015 The original author or authors
 * ------------------------------------------------------
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Eclipse Public License v1.0
 * and Apache License v2.0 which accompanies this distribution.
 *
 * The Eclipse Public License is available at
 * http://www.opensource.org/licenses/apache2.0.php
 *
 * You may elect to redistribute this code under either of these licenses.
 */
package org.red5.server.mqtt.auth;

import java.nio.charset.StandardCharsets;

import org.eclipse.moquette.proto.messages.AuthMessage;
import org.eclipse.moquette.proto.messages.ConnectMessage;
import org.red5.server.mqtt.IAuthenticator;
import org.red5.server.mqtt.IEnhancedAuthenticator;

/**
 * Example enhanced authenticator using a simple "username:password" payload.
 */
public class BasicEnhancedAuthenticator implements IAuthenticator, IEnhancedAuthenticator {

	private String username;
	private String password;
	private String authMethod = "basic";

	@Override
	public boolean checkValid(String user, String pwd) {
		if (username == null) {
			return true;
		}
		if (user == null) {
			return false;
		}
		if (!user.equals(username)) {
			return false;
		}
		if (password == null) {
			return true;
		}
		return password.equals(pwd);
	}

	@Override
	public AuthMessage onConnect(ConnectMessage connectMessage) {
		if (!authMethodMatches(connectMessage.getAuthMethod())) {
			return null;
		}
		byte[] data = connectMessage.getAuthData();
		if (data == null) {
			AuthMessage response = new AuthMessage();
			response.setReasonCode(AuthMessage.CONTINUE_AUTHENTICATION);
			response.setAuthMethod(authMethod);
			return response;
		}
		Credentials creds = decodeCredentials(data);
		if (creds != null && checkValid(creds.username, creds.password)) {
			AuthMessage response = new AuthMessage();
			response.setReasonCode(AuthMessage.SUCCESS);
			response.setAuthMethod(authMethod);
			return response;
		}
		return null;
	}

	@Override
	public AuthMessage onAuth(String clientId, AuthMessage authMessage) {
		if (authMessage.getAuthMethod() != null && !authMethodMatches(authMessage.getAuthMethod())) {
			return null;
		}
		byte[] data = authMessage.getAuthData();
		if (data == null) {
			AuthMessage response = new AuthMessage();
			response.setReasonCode(AuthMessage.CONTINUE_AUTHENTICATION);
			response.setAuthMethod(authMethod);
			return response;
		}
		Credentials creds = decodeCredentials(data);
		if (creds != null && checkValid(creds.username, creds.password)) {
			AuthMessage response = new AuthMessage();
			response.setReasonCode(AuthMessage.SUCCESS);
			response.setAuthMethod(authMethod);
			return response;
		}
		return null;
	}

	private boolean authMethodMatches(String method) {
		if (authMethod == null) {
			return true;
		}
		if (method == null) {
			return false;
		}
		return authMethod.equals(method);
	}

	private Credentials decodeCredentials(byte[] data) {
		String raw = new String(data, StandardCharsets.UTF_8);
		int idx = raw.indexOf(':');
		if (idx <= 0 || idx >= raw.length() - 1) {
			return null;
		}
		return new Credentials(raw.substring(0, idx), raw.substring(idx + 1));
	}

	private static final class Credentials {
		final String username;
		final String password;

		private Credentials(String username, String password) {
			this.username = username;
			this.password = password;
		}
	}

	public void setUsername(String username) {
		this.username = username;
	}

	public void setPassword(String password) {
		this.password = password;
	}

	public void setAuthMethod(String authMethod) {
		this.authMethod = authMethod;
	}
}
