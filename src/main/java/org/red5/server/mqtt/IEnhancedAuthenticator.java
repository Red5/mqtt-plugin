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
package org.red5.server.mqtt;

import org.eclipse.moquette.proto.messages.AuthMessage;
import org.eclipse.moquette.proto.messages.ConnectMessage;

/**
 * Optional MQTT 5.0 enhanced authentication hook.
 */
public interface IEnhancedAuthenticator {

	/**
	 * Handle the initial CONNECT authentication method/data (MQTT 5.0).
	 *
	 * @return an AUTH response to send, or null to fail authentication.
	 */
	AuthMessage onConnect(ConnectMessage connectMessage);

	/**
	 * Handle a subsequent AUTH exchange after CONNECT.
	 *
	 * @return an AUTH response to send, or null to fail authentication.
	 */
	AuthMessage onAuth(String clientId, AuthMessage authMessage);
}
