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
package org.eclipse.moquette.spi.impl.events;

import org.eclipse.moquette.proto.messages.AbstractMessage;
import org.eclipse.moquette.proto.messages.AbstractMessage.QOSType;
import java.util.ArrayList;
import java.util.List;

/**
 * Publish event.
 * 
 * @author andrea
 */
public class PublishEvent extends MessagingEvent {
	
	String m_topic;

	QOSType m_qos;

	byte[] m_message;

	boolean m_retain;

	String m_clientID;

	//Optional attribute, available only for QoS 1 and 2
	int m_msgID;

	//MQTT 5.0 message expiry timestamp (epoch ms). -1 means no expiry.
	long m_expiryAt = -1;
	Byte m_payloadFormatIndicator;
	String m_contentType;
	String m_responseTopic;
	byte[] m_correlationData;
	List<AbstractMessage.UserProperty> m_userProperties = new ArrayList<>();
	List<Integer> m_subscriptionIdentifiers = new ArrayList<>();

	public PublishEvent(String topic, QOSType qos, byte[] message, boolean retain, String clientID, Integer msgID) {
		m_topic = topic;
		m_qos = qos;
		m_message = message;
		m_retain = retain;
		m_clientID = clientID;
		if (qos != QOSType.MOST_ONE) {
			m_msgID = msgID;
		}
	}

	public void setExpiryIntervalSeconds(Integer expiryIntervalSeconds) {
		if (expiryIntervalSeconds == null) {
			return;
		}
		if (expiryIntervalSeconds <= 0) {
			m_expiryAt = 0;
			return;
		}
		m_expiryAt = System.currentTimeMillis() + (expiryIntervalSeconds * 1000L);
	}

	public void setExpiryAt(long expiryAt) {
		this.m_expiryAt = expiryAt;
	}

	public long getExpiryAt() {
		return m_expiryAt;
	}

	public boolean isExpired() {
		return m_expiryAt == 0 || (m_expiryAt > 0 && System.currentTimeMillis() > m_expiryAt);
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

	public List<AbstractMessage.UserProperty> getUserProperties() {
		return m_userProperties;
	}

	public void setUserProperties(List<AbstractMessage.UserProperty> userProperties) {
		m_userProperties = new ArrayList<>();
		if (userProperties != null) {
			m_userProperties.addAll(userProperties);
		}
	}

	public List<Integer> getSubscriptionIdentifiers() {
		return m_subscriptionIdentifiers;
	}

	public void setSubscriptionIdentifiers(List<Integer> subscriptionIdentifiers) {
		m_subscriptionIdentifiers = new ArrayList<>();
		if (subscriptionIdentifiers != null) {
			m_subscriptionIdentifiers.addAll(subscriptionIdentifiers);
		}
	}

	public String getTopic() {
		return m_topic;
	}

	public QOSType getQos() {
		return m_qos;
	}

	public byte[] getMessage() {
		return m_message;
	}

	public boolean isRetain() {
		return m_retain;
	}

	public String getClientID() {
		return m_clientID;
	}

	public int getMessageID() {
		return m_msgID;
	}

	@Override
	public String toString() {
		return "PublishEvent{" + "m_msgID=" + m_msgID + ", m_clientID='" + m_clientID + '\'' + ", m_retain=" + m_retain + ", m_qos=" + m_qos + ", m_topic='" + m_topic + '\'' + '}';
	}
}
