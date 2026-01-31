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
 * Publish message.
 *
 * @author andrea
 * @author Paul Gregoire
 */
public class PublishMessage extends MessageIDMessage {

	private String m_topicName;

	private byte[] m_payload;

	//MQTT 5.0 properties (subset)
	private Integer m_messageExpiryInterval;
	private Integer m_topicAlias;
	private Byte m_payloadFormatIndicator;
	private String m_contentType;
	private String m_responseTopic;
	private byte[] m_correlationData;
	private java.util.List<Integer> m_subscriptionIdentifiers = new java.util.ArrayList<>();

	public PublishMessage() {
		m_messageType = AbstractMessage.PUBLISH;
	}

	public String getTopicName() {
		return m_topicName;
	}

	public void setTopicName(String topicName) {
		this.m_topicName = topicName;
	}

	public byte[] getPayload() {
		return m_payload;
	}

	public void setPayload(byte[] payload) {
		this.m_payload = new byte[payload.length];
		System.arraycopy(payload, 0, this.m_payload, 0, payload.length);
	}

	public Integer getMessageExpiryInterval() {
		return m_messageExpiryInterval;
	}

	public void setMessageExpiryInterval(Integer messageExpiryInterval) {
		this.m_messageExpiryInterval = messageExpiryInterval;
	}

	public Integer getTopicAlias() {
		return m_topicAlias;
	}

	public void setTopicAlias(Integer topicAlias) {
		this.m_topicAlias = topicAlias;
	}

	public Byte getPayloadFormatIndicator() {
		return m_payloadFormatIndicator;
	}

	public void setPayloadFormatIndicator(Byte payloadFormatIndicator) {
		this.m_payloadFormatIndicator = payloadFormatIndicator;
	}

	public String getContentType() {
		return m_contentType;
	}

	public void setContentType(String contentType) {
		this.m_contentType = contentType;
	}

	public String getResponseTopic() {
		return m_responseTopic;
	}

	public void setResponseTopic(String responseTopic) {
		this.m_responseTopic = responseTopic;
	}

	public byte[] getCorrelationData() {
		return m_correlationData;
	}

	public void setCorrelationData(byte[] correlationData) {
		if (correlationData == null) {
			this.m_correlationData = null;
			return;
		}
		this.m_correlationData = new byte[correlationData.length];
		System.arraycopy(correlationData, 0, this.m_correlationData, 0, correlationData.length);
	}

	public java.util.List<Integer> getSubscriptionIdentifiers() {
		return m_subscriptionIdentifiers;
	}

	public void addSubscriptionIdentifier(Integer subscriptionIdentifier) {
		if (subscriptionIdentifier == null) {
			return;
		}
		m_subscriptionIdentifiers.add(subscriptionIdentifier);
	}

	public void setSubscriptionIdentifiers(java.util.List<Integer> subscriptionIdentifiers) {
		m_subscriptionIdentifiers = new java.util.ArrayList<>();
		if (subscriptionIdentifiers != null) {
			m_subscriptionIdentifiers.addAll(subscriptionIdentifiers);
		}
	}

}
