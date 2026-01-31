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
package org.red5.server.mqtt;


/**
 * Server constants keeper
 */
public class Constants {
	
    public static final String ATTR_CLIENTID = "ClientID";
    public static final String ATTR_CLEAN_SESSION = "cleanSession";
    public static final String ATTR_KEEP_ALIVE = "keepAlive";
    public static final String ATTR_SESSION_EXPIRY = "sessionExpiryInterval";
    public static final String ATTR_TOPIC_ALIAS = "topicAliasMap";
    public static final String ATTR_TOPIC_ALIAS_MAX = "topicAliasMaximum";
    public static final String ATTR_RECEIVE_MAXIMUM = "receiveMaximum";
    public static final String ATTR_CLIENT_MAX_PACKET_SIZE = "clientMaximumPacketSize";
    public static final String ATTR_SERVER_MAX_PACKET_SIZE = "serverMaximumPacketSize";
    public static final String ATTR_PENDING_CONNECT = "pendingConnect";
    public static final String ATTR_ENHANCED_AUTH_PENDING = "enhancedAuthPending";
    
    public static final int DEFAULT_CONNECT_TIMEOUT = 10;
    
}
