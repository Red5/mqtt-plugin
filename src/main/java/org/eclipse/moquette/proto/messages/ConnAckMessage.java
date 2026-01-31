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
 * The attributes Qos, Dup and Retain aren't used.
 * 
 * @author andrea
 */
public class ConnAckMessage extends AbstractMessage {
	
	public static final byte CONNECTION_ACCEPTED = 0x00;

	public static final byte UNNACEPTABLE_PROTOCOL_VERSION = 0x01;

	public static final byte IDENTIFIER_REJECTED = 0x02;

	public static final byte SERVER_UNAVAILABLE = 0x03;

	public static final byte BAD_USERNAME_OR_PASSWORD = 0x04;

	public static final byte NOT_AUTHORIZED = 0x05;

	// MQTT 5.0 CONNACK reason codes (subset used by this broker)
	public static final byte UNSUPPORTED_PROTOCOL_VERSION_5 = (byte) 0x84;

	public static final byte CLIENT_IDENTIFIER_NOT_VALID_5 = (byte) 0x85;

	public static final byte BAD_USERNAME_OR_PASSWORD_5 = (byte) 0x86;

	public static final byte NOT_AUTHORIZED_5 = (byte) 0x87;

	private byte m_returnCode;

	private boolean sessionPresent;

	private String reasonString;

	// MQTT 5.0 CONNACK properties (subset)
	private Integer sessionExpiryInterval;
	private Integer receiveMaximum;
	private Integer maximumQoS;
	private Boolean retainAvailable;
	private Integer maximumPacketSize;
	private Integer topicAliasMaximum;
	private Boolean wildcardSubscriptionAvailable;
	private Boolean subscriptionIdentifierAvailable;
	private Boolean sharedSubscriptionAvailable;
	private Integer serverKeepAlive;
	private String assignedClientIdentifier;
	private String responseInformation;
	private String serverReference;

	public ConnAckMessage() {
		m_messageType = AbstractMessage.CONNACK;
	}

	public byte getReturnCode() {
		return m_returnCode;
	}

	public void setReturnCode(byte returnCode) {
		this.m_returnCode = returnCode;
	}

	public boolean isSessionPresent() {
		return this.sessionPresent;
	}

	public void setSessionPresent(boolean present) {
		this.sessionPresent = present;
	}

	public String getReasonString() {
		return reasonString;
	}

	public void setReasonString(String reasonString) {
		this.reasonString = reasonString;
	}

	public Integer getSessionExpiryInterval() {
		return sessionExpiryInterval;
	}

	public void setSessionExpiryInterval(Integer sessionExpiryInterval) {
		this.sessionExpiryInterval = sessionExpiryInterval;
	}

	public Integer getReceiveMaximum() {
		return receiveMaximum;
	}

	public void setReceiveMaximum(Integer receiveMaximum) {
		this.receiveMaximum = receiveMaximum;
	}

	public Integer getMaximumQoS() {
		return maximumQoS;
	}

	public void setMaximumQoS(Integer maximumQoS) {
		this.maximumQoS = maximumQoS;
	}

	public Boolean getRetainAvailable() {
		return retainAvailable;
	}

	public void setRetainAvailable(Boolean retainAvailable) {
		this.retainAvailable = retainAvailable;
	}

	public Integer getMaximumPacketSize() {
		return maximumPacketSize;
	}

	public void setMaximumPacketSize(Integer maximumPacketSize) {
		this.maximumPacketSize = maximumPacketSize;
	}

	public Integer getTopicAliasMaximum() {
		return topicAliasMaximum;
	}

	public void setTopicAliasMaximum(Integer topicAliasMaximum) {
		this.topicAliasMaximum = topicAliasMaximum;
	}

	public Boolean getWildcardSubscriptionAvailable() {
		return wildcardSubscriptionAvailable;
	}

	public void setWildcardSubscriptionAvailable(Boolean wildcardSubscriptionAvailable) {
		this.wildcardSubscriptionAvailable = wildcardSubscriptionAvailable;
	}

	public Boolean getSubscriptionIdentifierAvailable() {
		return subscriptionIdentifierAvailable;
	}

	public void setSubscriptionIdentifierAvailable(Boolean subscriptionIdentifierAvailable) {
		this.subscriptionIdentifierAvailable = subscriptionIdentifierAvailable;
	}

	public Boolean getSharedSubscriptionAvailable() {
		return sharedSubscriptionAvailable;
	}

	public void setSharedSubscriptionAvailable(Boolean sharedSubscriptionAvailable) {
		this.sharedSubscriptionAvailable = sharedSubscriptionAvailable;
	}

	public Integer getServerKeepAlive() {
		return serverKeepAlive;
	}

	public void setServerKeepAlive(Integer serverKeepAlive) {
		this.serverKeepAlive = serverKeepAlive;
	}

	public String getAssignedClientIdentifier() {
		return assignedClientIdentifier;
	}

	public void setAssignedClientIdentifier(String assignedClientIdentifier) {
		this.assignedClientIdentifier = assignedClientIdentifier;
	}

	public String getResponseInformation() {
		return responseInformation;
	}

	public void setResponseInformation(String responseInformation) {
		this.responseInformation = responseInformation;
	}

	public String getServerReference() {
		return serverReference;
	}

	public void setServerReference(String serverReference) {
		this.serverReference = serverReference;
	}
	
}
