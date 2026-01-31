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
package org.eclipse.moquette.spi.impl.storage;

import java.io.Serializable;

import org.eclipse.moquette.proto.messages.AbstractMessage;
import org.eclipse.moquette.proto.messages.AbstractMessage.QOSType;
import org.eclipse.moquette.spi.impl.events.PublishEvent;
import java.util.ArrayList;
import java.util.List;

/**
 * Publish event serialized to the DB.
 * 
 * @author andrea
 */
public class StoredPublishEvent implements Serializable {

	private static final long serialVersionUID = -5247155687903489282L;

	String m_topic;

	QOSType m_qos;

	byte[] m_message;

	boolean m_retain;

	String m_clientID;

	//Optional attribute, available only fo QoS 1 and 2
	int m_msgID;

	//MQTT 5.0 message expiry timestamp (epoch ms). -1 means no expiry.
	long m_expiryAt = -1;
	Byte m_payloadFormatIndicator;
	String m_contentType;
	String m_responseTopic;
	byte[] m_correlationData;
	List<AbstractMessage.UserProperty> m_userProperties = new ArrayList<>();
	List<Integer> m_subscriptionIdentifiers = new ArrayList<>();

	public StoredPublishEvent(PublishEvent wrapped) {
		m_topic = wrapped.getTopic();
		m_qos = wrapped.getQos();
		m_retain = wrapped.isRetain();
		m_clientID = wrapped.getClientID();
		m_msgID = wrapped.getMessageID();
		m_message = wrapped.getMessage();
		m_expiryAt = wrapped.getExpiryAt();
		m_payloadFormatIndicator = wrapped.getPayloadFormatIndicator();
		m_contentType = wrapped.getContentType();
		m_responseTopic = wrapped.getResponseTopic();
		byte[] correlationData = wrapped.getCorrelationData();
		if (correlationData != null) {
			m_correlationData = new byte[correlationData.length];
			System.arraycopy(correlationData, 0, m_correlationData, 0, correlationData.length);
		} else {
			m_correlationData = null;
		}
		m_userProperties = new ArrayList<>();
		if (wrapped.getUserProperties() != null) {
			m_userProperties.addAll(wrapped.getUserProperties());
		}
		m_subscriptionIdentifiers = new ArrayList<>();
		if (wrapped.getSubscriptionIdentifiers() != null) {
			m_subscriptionIdentifiers.addAll(wrapped.getSubscriptionIdentifiers());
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

	public long getExpiryAt() {
		return m_expiryAt;
	}

	public Byte getPayloadFormatIndicator() {
		return m_payloadFormatIndicator;
	}

	public String getContentType() {
		return m_contentType;
	}

	public String getResponseTopic() {
		return m_responseTopic;
	}

	public byte[] getCorrelationData() {
		return m_correlationData;
	}

	public List<AbstractMessage.UserProperty> getUserProperties() {
		return m_userProperties;
	}

	public List<Integer> getSubscriptionIdentifiers() {
		return m_subscriptionIdentifiers;
	}
}
