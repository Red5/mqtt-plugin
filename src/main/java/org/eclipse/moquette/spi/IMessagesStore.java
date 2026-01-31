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
package org.eclipse.moquette.spi;

import java.io.Serializable;
import java.util.Collection;
import java.util.List;

import org.eclipse.moquette.proto.messages.AbstractMessage;
import org.eclipse.moquette.spi.impl.events.PublishEvent;

/**
 * Defines the SPI to be implemented by a StorageService that handle persistence of messages
 */
public interface IMessagesStore {

	public static class StoredMessage implements Serializable {

		private static final long serialVersionUID = -7198560342487685314L;

		final AbstractMessage.QOSType m_qos;

		final byte[] m_payload;

		final String m_topic;

		final long m_expiryAt;

		final Byte m_payloadFormatIndicator;

		final String m_contentType;

		final String m_responseTopic;

		final byte[] m_correlationData;

		final List<AbstractMessage.UserProperty> m_userProperties;

		public StoredMessage(byte[] message, AbstractMessage.QOSType qos, String topic) {
			this(message, qos, topic, -1, null, null, null, null, null);
		}

		public StoredMessage(byte[] message, AbstractMessage.QOSType qos, String topic, long expiryAt) {
			this(message, qos, topic, expiryAt, null, null, null, null, null);
		}

		public StoredMessage(byte[] message, AbstractMessage.QOSType qos, String topic, long expiryAt,
							 Byte payloadFormatIndicator, String contentType, String responseTopic, byte[] correlationData,
							 List<AbstractMessage.UserProperty> userProperties) {
			m_qos = qos;
			m_payload = message;
			m_topic = topic;
			m_expiryAt = expiryAt;
			m_payloadFormatIndicator = payloadFormatIndicator;
			m_contentType = contentType;
			m_responseTopic = responseTopic;
			if (correlationData != null) {
				m_correlationData = new byte[correlationData.length];
				System.arraycopy(correlationData, 0, m_correlationData, 0, correlationData.length);
			} else {
				m_correlationData = null;
			}
			if (userProperties != null) {
				m_userProperties = new java.util.ArrayList<>(userProperties);
			} else {
				m_userProperties = new java.util.ArrayList<>();
			}
		}

		public AbstractMessage.QOSType getQos() {
			return m_qos;
		}

		public byte[] getPayload() {
			return m_payload;
		}

		public String getTopic() {
			return m_topic;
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
	}

	/**
	 * Used to initialize all persistent store structures
	 * */
	void initStore();

	/**
	 * Persist the message. If the message is empty then the topic is cleaned, else it's stored.
	 */
	void storeRetained(String topic, byte[] message, AbstractMessage.QOSType qos, long expiryAt);

	default void storeRetained(String topic, byte[] message, AbstractMessage.QOSType qos, long expiryAt,
							   Byte payloadFormatIndicator, String contentType, String responseTopic, byte[] correlationData,
							   List<AbstractMessage.UserProperty> userProperties) {
		storeRetained(topic, message, qos, expiryAt);
	}

	/**
	 * Return a list of retained messages that satisfy the condition.
	 */
	Collection<StoredMessage> searchMatching(IMatchingCondition condition);

	void storePublishForFuture(PublishEvent evt);

	/**
	 * Return the list of persisted publishes for the given clientID. For QoS1 and QoS2 with clean session flag, this method return the list of missed publish events while the client was disconnected.
	 */
	List<PublishEvent> listMessagesInSession(String clientID);

	void removeMessageInSession(String clientID, int packetID);

	void dropMessagesInSession(String clientID);

	void cleanInFlight(String clientID, int packetID);

	void addInFlight(PublishEvent evt, String clientID, int packetID);

	/**
	 * Return the next valid packetIdentifer for the given client session.
	 * */
	int nextPacketID(String clientID);

	void close();

	void persistQoS2Message(String publishKey, PublishEvent evt);

	void removeQoS2Message(String publishKey);

	PublishEvent retrieveQoS2Message(String publishKey);

	void cleanRetained(String topic);
}
