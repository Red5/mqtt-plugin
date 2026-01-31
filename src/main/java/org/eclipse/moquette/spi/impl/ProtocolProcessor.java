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
package org.eclipse.moquette.spi.impl;

import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

import org.eclipse.moquette.proto.messages.AbstractMessage;
import org.eclipse.moquette.proto.messages.AbstractMessage.QOSType;
import org.eclipse.moquette.proto.messages.AuthMessage;
import org.eclipse.moquette.proto.messages.ConnAckMessage;
import org.eclipse.moquette.proto.messages.ConnectMessage;
import org.eclipse.moquette.proto.messages.DisconnectMessage;
import org.eclipse.moquette.proto.messages.PubAckMessage;
import org.eclipse.moquette.proto.messages.PubCompMessage;
import org.eclipse.moquette.proto.messages.PubRecMessage;
import org.eclipse.moquette.proto.messages.PubRelMessage;
import org.eclipse.moquette.proto.messages.PublishMessage;
import org.eclipse.moquette.proto.messages.SubAckMessage;
import org.eclipse.moquette.proto.messages.SubscribeMessage;
import org.eclipse.moquette.proto.messages.UnsubAckMessage;
import org.eclipse.moquette.proto.messages.UnsubscribeMessage;
import org.eclipse.moquette.spi.IMatchingCondition;
import org.eclipse.moquette.spi.IMessagesStore;
import org.eclipse.moquette.spi.ISessionsStore;
import org.eclipse.moquette.spi.impl.events.LostConnectionEvent;
import org.eclipse.moquette.spi.impl.events.MessagingEvent;
import org.eclipse.moquette.spi.impl.events.OutputMessagingEvent;
import org.eclipse.moquette.spi.impl.events.PubAckEvent;
import org.eclipse.moquette.spi.impl.events.PublishEvent;
import org.eclipse.moquette.spi.impl.subscriptions.Subscription;
import org.eclipse.moquette.spi.impl.subscriptions.SubscriptionsStore;
import org.red5.server.mqtt.ConnectionDescriptor;
import org.red5.server.mqtt.Constants;
import org.red5.server.mqtt.codec.MQTTDecoder;
import org.red5.server.mqtt.IAuthenticator;
import org.red5.server.mqtt.IEnhancedAuthenticator;
import org.red5.server.mqtt.ServerChannel;
import org.red5.server.mqtt.codec.MQTTProtocol;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.lmax.disruptor.EventHandler;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.dsl.Disruptor;

/**
 * Class responsible to handle the logic of MQTT protocol it's the director of the protocol execution.
 * 
 * Used by the front facing class SimpleMessaging.
 * 
 * @author andrea
 */
class ProtocolProcessor implements EventHandler<ValueEvent> {

	static final class WillMessage {
		
		private final String topic;

		private final ByteBuffer payload;

		private final boolean retained;

		private final QOSType qos;

		private final long delaySeconds;

		public WillMessage(String topic, byte[] payload, boolean retained, QOSType qos, long delaySeconds) {
			this.topic = topic;
			this.payload = ByteBuffer.wrap(payload);
			this.retained = retained;
			this.qos = qos;
			this.delaySeconds = delaySeconds;
		}

		public WillMessage(String topic, ByteBuffer payload, boolean retained, QOSType qos, long delaySeconds) {
			this.topic = topic;
			this.payload = payload;
			this.retained = retained;
			this.qos = qos;
			this.delaySeconds = delaySeconds;
		}

		public String getTopic() {
			return topic;
		}

		public ByteBuffer getPayload() {
			return payload;
		}

		public boolean isRetained() {
			return retained;
		}

		public QOSType getQos() {
			return qos;
		}

		public long getDelaySeconds() {
			return delaySeconds;
		}

	}

	private static final Logger LOG = LoggerFactory.getLogger(ProtocolProcessor.class);

	private Map<String, ConnectionDescriptor> m_clientIDs = new HashMap<>();

	private SubscriptionsStore subscriptions;

	private IMessagesStore m_messagesStore;

	private ISessionsStore m_sessionsStore;

	private IAuthenticator m_authenticator;

	//maps clientID to Will testament, if specified on CONNECT
	private Map<String, WillMessage> m_willStore = new HashMap<>();

	private Map<String, ScheduledFuture<?>> m_willFutures = new HashMap<>();

	private ThreadFactory threadFactory;

	private RingBuffer<ValueEvent> m_ringBuffer;

	private Set<Byte> supportedProtocolVersions = new HashSet<>(Arrays.asList(
			MQTTProtocol.VERSION_3_1,
			MQTTProtocol.VERSION_3_1_1,
			MQTTProtocol.VERSION_5_0));

	private ScheduledExecutorService willExecutor = Executors.newSingleThreadScheduledExecutor();

	private Map<String, ScheduledFuture<?>> sessionExpiryFutures = new HashMap<>();

	private int defaultSessionExpiryInterval = -1;

	private int defaultMessageExpiryInterval = -1;

	private int topicAliasMaximum = 0;

	private int receiveMaximumDefault = -1;

	private int maximumQoS = 2;

	private boolean retainAvailable = true;

	private boolean wildcardSubscriptionAvailable = true;

	private boolean subscriptionIdentifierAvailable = true;

	private boolean sharedSubscriptionAvailable = false;

	private int serverKeepAlive = -1;

	private Map<String, Integer> inflightCounts = new HashMap<>();

	private Map<String, java.util.ArrayDeque<PendingPublish>> pendingPublishes = new HashMap<>();

	private static final class PendingPublish {
		@SuppressWarnings("unused")
		final String clientId;
		final String topic;
		final AbstractMessage.QOSType qos;
		final byte[] message;
		final boolean retained;
		final Integer messageID;
		final Integer expirySeconds;
		final Byte payloadFormatIndicator;
		final String contentType;
		final String responseTopic;
		final byte[] correlationData;
		final List<AbstractMessage.UserProperty> userProperties;
		final List<Integer> subscriptionIdentifiers;

		PendingPublish(String clientId, String topic, AbstractMessage.QOSType qos, byte[] message, boolean retained,
					   Integer messageID, Integer expirySeconds, Byte payloadFormatIndicator, String contentType,
					   String responseTopic, byte[] correlationData, List<AbstractMessage.UserProperty> userProperties,
					   List<Integer> subscriptionIdentifiers) {
			this.clientId = clientId;
			this.topic = topic;
			this.qos = qos;
			this.message = message;
			this.retained = retained;
			this.messageID = messageID;
			this.expirySeconds = expirySeconds;
			this.payloadFormatIndicator = payloadFormatIndicator;
			this.contentType = contentType;
			this.responseTopic = responseTopic;
			this.correlationData = correlationData;
			this.userProperties = userProperties;
			this.subscriptionIdentifiers = subscriptionIdentifiers;
		}
	}

	ProtocolProcessor() {
	}

	/**
	 * @param subscriptions
	 *            the subscription store where are stored all the existing clients subscriptions.
	 * @param storageService
	 *            the persistent store to use for save/load of messages for QoS1 and QoS2 handling.
	 * @param sessionsStore
	 *            the clients sessions store, used to persist subscriptions.
	 * @param authenticator
	 *            the authenticator used in connect messages
	 */
	void init(SubscriptionsStore subscriptions, IMessagesStore storageService, ISessionsStore sessionsStore, IAuthenticator authenticator) {
		//m_clientIDs = clientIDs;
		this.subscriptions = subscriptions;
		LOG.debug("subscription tree on init {}", subscriptions.dumpTree());
		m_authenticator = authenticator;
		m_messagesStore = storageService;
		m_sessionsStore = sessionsStore;

		//init the output ringbuffer
		threadFactory = Executors.defaultThreadFactory();
		Disruptor<ValueEvent> disruptor = new Disruptor<ValueEvent>(ValueEvent.EVENT_FACTORY, 1024 * 32, threadFactory);
		disruptor.handleEventsWith(this);
		disruptor.start();

		// Get the ring buffer from the Disruptor to be used for publishing.
		m_ringBuffer = disruptor.getRingBuffer();
	}

	@MQTTMessage(message = ConnectMessage.class)
	void processConnect(ServerChannel session, ConnectMessage msg) {
		LOG.debug("CONNECT for client <{}>", msg.getClientID());
		if (!supportedProtocolVersions.contains(msg.getProcotolVersion())) {
			ConnAckMessage badProto = new ConnAckMessage();
			badProto.setReturnCode(mapConnAckCode(msg.getProcotolVersion(), ConnAckMessage.UNNACEPTABLE_PROTOCOL_VERSION));
			LOG.warn("processConnect sent bad proto ConnAck");
			session.write(badProto);
			session.close(false);
			return;
		}

		if (msg.getClientID() == null || msg.getClientID().length() == 0) {
			ConnAckMessage okResp = new ConnAckMessage();
			okResp.setReturnCode(mapConnAckCode(msg.getProcotolVersion(), ConnAckMessage.IDENTIFIER_REJECTED));
			session.write(okResp);
			return;
		}

		if (handleEnhancedAuthOnConnect(session, msg)) {
			return;
		}

		completeConnect(session, msg);
	}

	private boolean handleEnhancedAuthOnConnect(ServerChannel session, ConnectMessage msg) {
		if (msg.getProcotolVersion() != MQTTProtocol.VERSION_5_0 || msg.getAuthMethod() == null) {
			return false;
		}
		if (!(m_authenticator instanceof IEnhancedAuthenticator)) {
			ConnAckMessage resp = new ConnAckMessage();
			resp.setReturnCode(mapConnAckCode(msg.getProcotolVersion(), ConnAckMessage.NOT_AUTHORIZED));
			session.write(resp);
			session.close(false);
			return true;
		}
		AuthMessage authResponse = ((IEnhancedAuthenticator) m_authenticator).onConnect(msg);
		if (authResponse == null) {
			ConnAckMessage resp = new ConnAckMessage();
			resp.setReturnCode(mapConnAckCode(msg.getProcotolVersion(), ConnAckMessage.NOT_AUTHORIZED));
			session.write(resp);
			session.close(false);
			return true;
		}
		if (authResponse.getReasonCode() == AuthMessage.CONTINUE_AUTHENTICATION) {
			session.setAttribute(Constants.ATTR_PENDING_CONNECT, msg);
			session.setAttribute(Constants.ATTR_ENHANCED_AUTH_PENDING, Boolean.TRUE);
			session.setAttribute(Constants.ATTR_CLIENTID, msg.getClientID());
			session.write(authResponse);
			return true;
		}
		if (authResponse.getReasonCode() != AuthMessage.SUCCESS) {
			ConnAckMessage resp = new ConnAckMessage();
			resp.setReturnCode(mapConnAckCode(msg.getProcotolVersion(), ConnAckMessage.NOT_AUTHORIZED));
			session.write(resp);
			session.close(false);
			return true;
		}
		return false;
	}

	private void completeConnect(ServerChannel session, ConnectMessage msg) {
		//if an old client with the same ID already exists close its session.
		if (m_clientIDs.containsKey(msg.getClientID())) {
			LOG.info("Found an existing connection with same client ID <{}>, forcing to close", msg.getClientID());
			//clean the subscriptions if the old used a cleanSession = true
			ServerChannel oldSession = m_clientIDs.get(msg.getClientID()).getSession();
			boolean cleanSession = (Boolean) oldSession.getAttribute(Constants.ATTR_CLEAN_SESSION);
			if (cleanSession) {
				//cleanup topic subscriptions
				cleanSession(msg.getClientID());
			}

			oldSession.close(false);
			LOG.debug("Existing connection with same client ID <{}>, forced to close", msg.getClientID());
		}
		cancelWillFuture(msg.getClientID());
		cancelSessionExpiry(msg.getClientID());

		ConnectionDescriptor connDescr = new ConnectionDescriptor(msg.getClientID(), session, msg.isCleanSession());
		m_clientIDs.put(msg.getClientID(), connDescr);

		int keepAlive = msg.getKeepAlive();
		LOG.debug("Connect with keepAlive {} s", keepAlive);
		session.setAttribute(Constants.ATTR_KEEP_ALIVE, keepAlive);
		session.setAttribute(Constants.ATTR_CLEAN_SESSION, msg.isCleanSession());
		if (msg.getProcotolVersion() == MQTTProtocol.VERSION_5_0) {
			int expiry = msg.getSessionExpiryInterval();
			if (expiry < 0) {
				expiry = defaultSessionExpiryInterval;
			}
			session.setAttribute(Constants.ATTR_SESSION_EXPIRY, expiry);
			session.setAttribute(Constants.ATTR_TOPIC_ALIAS_MAX, topicAliasMaximum);
			int receiveMax = msg.getReceiveMaximum();
			if (receiveMax < 0) {
				receiveMax = receiveMaximumDefault;
			}
			session.setAttribute(Constants.ATTR_RECEIVE_MAXIMUM, receiveMax);
			int clientMaxPacket = msg.getMaximumPacketSize();
			if (clientMaxPacket > 0) {
				session.setAttribute(Constants.ATTR_CLIENT_MAX_PACKET_SIZE, clientMaxPacket);
			}
		}
		//used to track the client in the subscription and publishing phases.
		session.setAttribute(Constants.ATTR_CLIENTID, msg.getClientID());
		LOG.debug("Connect create session <{}>", session);

		session.setIdleTime(Math.round(keepAlive * 1.5f));

		//Handle will flag
		if (msg.isWillFlag()) {
			AbstractMessage.QOSType willQos = AbstractMessage.QOSType.values()[msg.getWillQos()];
			byte[] willPayload = msg.getWillMessage().getBytes();
			ByteBuffer bb = (ByteBuffer) ByteBuffer.allocate(willPayload.length).put(willPayload).flip();
			//save the will testment in the clientID store
			long willDelay = msg.getProcotolVersion() == MQTTProtocol.VERSION_5_0 ? msg.getWillDelayInterval() : 0;
			WillMessage will = new WillMessage(msg.getWillTopic(), bb, msg.isWillRetain(), willQos, willDelay);
			m_willStore.put(msg.getClientID(), will);
		}

		//handle user authentication
		if (msg.isUserFlag()) {
			String pwd = null;
			if (msg.isPasswordFlag()) {
				pwd = msg.getPassword();
			}
			if (!m_authenticator.checkValid(msg.getUsername(), pwd)) {
				ConnAckMessage okResp = new ConnAckMessage();
				okResp.setReturnCode(mapConnAckCode(msg.getProcotolVersion(), ConnAckMessage.BAD_USERNAME_OR_PASSWORD));
				session.write(okResp);
				return;
			}
		}

		subscriptions.activate(msg.getClientID());

		//handle clean session flag
		if (msg.isCleanSession()) {
			//remove all prev subscriptions
			//cleanup topic subscriptions
			cleanSession(msg.getClientID());
		}

		ConnAckMessage okResp = new ConnAckMessage();
		okResp.setReturnCode(mapConnAckCode(msg.getProcotolVersion(), ConnAckMessage.CONNECTION_ACCEPTED));
		if (!msg.isCleanSession() && m_sessionsStore.contains(msg.getClientID())) {
			okResp.setSessionPresent(true);
		}
		if (msg.getProcotolVersion() == MQTTProtocol.VERSION_5_0) {
			Object expiryAttr = session.getAttribute(Constants.ATTR_SESSION_EXPIRY);
			if (expiryAttr instanceof Integer) {
				okResp.setSessionExpiryInterval((Integer) expiryAttr);
			}
			Object receiveMaxAttr = session.getAttribute(Constants.ATTR_RECEIVE_MAXIMUM);
			if (receiveMaxAttr instanceof Integer) {
				int receiveMax = (Integer) receiveMaxAttr;
				if (receiveMax > 0) {
					okResp.setReceiveMaximum(receiveMax);
				}
			}
			Object aliasMaxAttr = session.getAttribute(Constants.ATTR_TOPIC_ALIAS_MAX);
			if (aliasMaxAttr instanceof Integer) {
				int aliasMax = (Integer) aliasMaxAttr;
				if (aliasMax > 0) {
					okResp.setTopicAliasMaximum(aliasMax);
				}
			}
			Object maxPacketAttr = session.getAttribute(Constants.ATTR_SERVER_MAX_PACKET_SIZE);
			if (maxPacketAttr instanceof Integer) {
				int maxPacket = (Integer) maxPacketAttr;
				if (maxPacket > 0) {
					okResp.setMaximumPacketSize(maxPacket);
				}
			}
			okResp.setMaximumQoS(maximumQoS);
			okResp.setRetainAvailable(retainAvailable);
			okResp.setWildcardSubscriptionAvailable(wildcardSubscriptionAvailable);
			okResp.setSubscriptionIdentifierAvailable(subscriptionIdentifierAvailable);
			okResp.setSharedSubscriptionAvailable(sharedSubscriptionAvailable);
			if (serverKeepAlive > 0) {
				okResp.setServerKeepAlive(serverKeepAlive);
			}
		}
		session.write(okResp);

		LOG.info("Create persistent session for clientID <{}>", msg.getClientID());
		m_sessionsStore.addNewSubscription(Subscription.createEmptySubscription(msg.getClientID(), true), msg.getClientID()); //null means EmptySubscription
		LOG.info("Connected client ID <{}> with clean session {}", msg.getClientID(), msg.isCleanSession());
		if (!msg.isCleanSession()) {
			//force the republish of stored QoS1 and QoS2
			republishStoredInSession(msg.getClientID());
		}
	}

	@MQTTMessage(message = AuthMessage.class)
	void processAuth(ServerChannel session, AuthMessage msg) {
		if (getProtocolVersion(session) != MQTTProtocol.VERSION_5_0) {
			throw new RuntimeException("AUTH is only valid for MQTT 5.0");
		}
		if (!(m_authenticator instanceof IEnhancedAuthenticator)) {
			DisconnectMessage disconnect = new DisconnectMessage();
			disconnect.setReasonCode(DisconnectMessage.BAD_AUTHENTICATION_METHOD);
			session.write(disconnect);
			session.close(false);
			return;
		}
		String clientId = (String) session.getAttribute(Constants.ATTR_CLIENTID);
		AuthMessage response = ((IEnhancedAuthenticator) m_authenticator).onAuth(clientId, msg);
		if (response == null) {
			DisconnectMessage disconnect = new DisconnectMessage();
			disconnect.setReasonCode(DisconnectMessage.NOT_AUTHORIZED);
			session.write(disconnect);
			session.close(false);
			return;
		}
		if (response.getReasonCode() == AuthMessage.CONTINUE_AUTHENTICATION || response.getReasonCode() == AuthMessage.RE_AUTHENTICATE) {
			session.write(response);
			return;
		}
		if (response.getReasonCode() == AuthMessage.SUCCESS) {
			Object pending = session.getAttribute(Constants.ATTR_PENDING_CONNECT);
			if (pending instanceof ConnectMessage) {
				session.setAttribute(Constants.ATTR_PENDING_CONNECT, null);
				session.setAttribute(Constants.ATTR_ENHANCED_AUTH_PENDING, null);
				completeConnect(session, (ConnectMessage) pending);
			}
			return;
		}
		DisconnectMessage disconnect = new DisconnectMessage();
		disconnect.setReasonCode(DisconnectMessage.NOT_AUTHORIZED);
		session.write(disconnect);
		session.close(false);
	}

	void setSupportedProtocolVersions(Set<Byte> supportedProtocolVersions) {
		if (supportedProtocolVersions != null && !supportedProtocolVersions.isEmpty()) {
			this.supportedProtocolVersions = new HashSet<>(supportedProtocolVersions);
		}
	}

	void setDefaultSessionExpiryInterval(int seconds) {
		this.defaultSessionExpiryInterval = seconds;
	}

	void setDefaultMessageExpiryInterval(int seconds) {
		this.defaultMessageExpiryInterval = seconds;
	}

	void setTopicAliasMaximum(int max) {
		this.topicAliasMaximum = max;
	}

	void setReceiveMaximumDefault(int max) {
		this.receiveMaximumDefault = max;
	}

	void setMaximumQoS(int maximumQoS) {
		this.maximumQoS = maximumQoS;
	}

	void setRetainAvailable(boolean retainAvailable) {
		this.retainAvailable = retainAvailable;
	}

	void setWildcardSubscriptionAvailable(boolean wildcardSubscriptionAvailable) {
		this.wildcardSubscriptionAvailable = wildcardSubscriptionAvailable;
	}

	void setSubscriptionIdentifierAvailable(boolean subscriptionIdentifierAvailable) {
		this.subscriptionIdentifierAvailable = subscriptionIdentifierAvailable;
	}

	void setSharedSubscriptionAvailable(boolean sharedSubscriptionAvailable) {
		this.sharedSubscriptionAvailable = sharedSubscriptionAvailable;
	}

	void setServerKeepAlive(int serverKeepAlive) {
		this.serverKeepAlive = serverKeepAlive;
	}

	private byte mapConnAckCode(byte protocolVersion, byte v311Code) {
		if (protocolVersion != MQTTProtocol.VERSION_5_0) {
			return v311Code;
		}
		switch (v311Code) {
			case ConnAckMessage.CONNECTION_ACCEPTED:
				return ConnAckMessage.CONNECTION_ACCEPTED;
			case ConnAckMessage.UNNACEPTABLE_PROTOCOL_VERSION:
				return ConnAckMessage.UNSUPPORTED_PROTOCOL_VERSION_5;
			case ConnAckMessage.IDENTIFIER_REJECTED:
				return ConnAckMessage.CLIENT_IDENTIFIER_NOT_VALID_5;
			case ConnAckMessage.BAD_USERNAME_OR_PASSWORD:
				return ConnAckMessage.BAD_USERNAME_OR_PASSWORD_5;
			case ConnAckMessage.NOT_AUTHORIZED:
				return ConnAckMessage.NOT_AUTHORIZED_5;
			default:
				return v311Code;
		}
	}

	/**
	 * Republish QoS1 and QoS2 messages stored into the session for the clientID.
	 * */
	private void republishStoredInSession(String clientID) {
		LOG.trace("republishStoredInSession for client <{}>", clientID);
		List<PublishEvent> publishedEvents = m_messagesStore.listMessagesInSession(clientID);
		if (publishedEvents.isEmpty()) {
			LOG.info("No stored messages for client <{}>", clientID);
			return;
		}

		LOG.info("republishing stored messages to client <{}>", clientID);
		for (PublishEvent pubEvt : publishedEvents) {
			Integer expirySeconds = computeRemainingExpirySeconds(pubEvt.getExpiryAt());
			sendPublish(pubEvt.getClientID(), pubEvt.getTopic(), pubEvt.getQos(), pubEvt.getMessage(), false,
					pubEvt.getMessageID(), expirySeconds, pubEvt.getPayloadFormatIndicator(),
					pubEvt.getContentType(), pubEvt.getResponseTopic(), pubEvt.getCorrelationData(),
					pubEvt.getUserProperties(), pubEvt.getSubscriptionIdentifiers());
			m_messagesStore.removeMessageInSession(clientID, pubEvt.getMessageID());
		}
	}

	@MQTTMessage(message = PubAckMessage.class)
	void processPubAck(ServerChannel session, PubAckMessage msg) {
		String clientID = (String) session.getAttribute(Constants.ATTR_CLIENTID);
		int messageID = msg.getMessageID();
		//Remove the message from message store
		m_messagesStore.removeMessageInSession(clientID, messageID);
		releaseInFlightSlot(clientID, AbstractMessage.QOSType.LEAST_ONE);
	}

	private void cleanSession(String clientID) {
		LOG.info("cleaning old saved subscriptions for client <{}>", clientID);
		//remove from log all subscriptions
		m_sessionsStore.wipeSubscriptions(clientID);
		subscriptions.removeForClient(clientID);

		//remove also the messages stored of type QoS1/2
		m_messagesStore.dropMessagesInSession(clientID);
	}

	@MQTTMessage(message = PublishMessage.class)
	void processPublish(ServerChannel session, PublishMessage msg) {
		LOG.trace("PUB --PUBLISH--> SRV processPublish invoked with {}", msg);
		String clientID = (String) session.getAttribute(Constants.ATTR_CLIENTID);
		final String topic = msg.getTopicName();
		final AbstractMessage.QOSType qos = msg.getQos();
		final byte[] message = msg.getPayload();
		boolean retain = msg.isRetainFlag();
		Integer expiryInterval = msg.getMessageExpiryInterval();
		if (expiryInterval == null && defaultMessageExpiryInterval > 0) {
			expiryInterval = defaultMessageExpiryInterval;
		}
		processPublish(clientID, topic, qos, message, retain, msg.getMessageID(), expiryInterval,
				msg.getPayloadFormatIndicator(), msg.getContentType(), msg.getResponseTopic(), msg.getCorrelationData(),
				msg.getUserProperties());
	}

	private void processPublish(String clientID, String topic, QOSType qos, byte[] message, boolean retain,
								Integer messageID, Integer expiryInterval, Byte payloadFormatIndicator,
								String contentType, String responseTopic, byte[] correlationData,
								List<AbstractMessage.UserProperty> userProperties) {
		LOG.info("PUBLISH from clientID <{}> on topic <{}> with QoS {}", clientID, topic, qos);

		if (expiryInterval != null && expiryInterval == 0) {
			return;
		}

		if (qos == AbstractMessage.QOSType.MOST_ONE) { //QoS0
			forward2Subscribers(topic, qos, message, retain, messageID, expiryInterval,
					payloadFormatIndicator, contentType, responseTopic, correlationData, userProperties, null);
		} else if (qos == AbstractMessage.QOSType.LEAST_ONE) {
			PublishEvent inFlightEvt = new PublishEvent(topic, qos, message, retain, clientID, messageID);
			inFlightEvt.setExpiryIntervalSeconds(expiryInterval);
			inFlightEvt.setPayloadFormatIndicator(payloadFormatIndicator);
			inFlightEvt.setContentType(contentType);
			inFlightEvt.setResponseTopic(responseTopic);
			inFlightEvt.setCorrelationData(correlationData);
			inFlightEvt.setUserProperties(userProperties);
			if (inFlightEvt.isExpired()) {
				return;
			}
			//TODO use a message store for TO PUBLISH MESSAGES it has nothing to do with inFlight!!
			m_messagesStore.addInFlight(inFlightEvt, clientID, messageID);
			forward2Subscribers(topic, qos, message, retain, messageID, expiryInterval,
					payloadFormatIndicator, contentType, responseTopic, correlationData, userProperties, null);
			m_messagesStore.cleanInFlight(clientID, messageID);
			//NB the PUB_ACK could be sent also after the addInFlight
			sendPubAck(new PubAckEvent(messageID, clientID));
			LOG.debug("replying with PubAck to MSG ID {}", messageID);
		} else if (qos == AbstractMessage.QOSType.EXACTLY_ONCE) {
			String publishKey = String.format("%s%d", clientID, messageID);
			//store the message in temp store
			PublishEvent qos2Persistent = new PublishEvent(topic, qos, message, retain, clientID, messageID);
			qos2Persistent.setExpiryIntervalSeconds(expiryInterval);
			qos2Persistent.setPayloadFormatIndicator(payloadFormatIndicator);
			qos2Persistent.setContentType(contentType);
			qos2Persistent.setResponseTopic(responseTopic);
			qos2Persistent.setCorrelationData(correlationData);
			qos2Persistent.setUserProperties(userProperties);
			if (qos2Persistent.isExpired()) {
				return;
			}
			m_messagesStore.persistQoS2Message(publishKey, qos2Persistent);
			sendPubRec(clientID, messageID);
			//Next the client will send us a pub rel
			//NB publish to subscribers for QoS 2 happen upon PUBREL from publisher
		}

		if (retain) {
			if (qos == AbstractMessage.QOSType.MOST_ONE) {
				//QoS == 0 && retain => clean old retained 
				m_messagesStore.cleanRetained(topic);
			} else {
				long expiryAt = computeExpiryAt(expiryInterval);
				m_messagesStore.storeRetained(topic, message, qos, expiryAt,
						payloadFormatIndicator, contentType, responseTopic, correlationData, userProperties);
			}
		}
	}

	/**
	 * Specialized version to publish will testament message.
	 */
	private void forwardPublishWill(WillMessage will, String clientID) {
		//it has just to publish the message downstream to the subscribers
		final String topic = will.getTopic();
		final AbstractMessage.QOSType qos = will.getQos();
		final ByteBuffer message = will.getPayload();
		boolean retain = will.isRetained();
		//NB it's a will publish, it needs a PacketIdentifier for this conn, default to 1
		if (qos == AbstractMessage.QOSType.MOST_ONE) {
			forward2Subscribers(topic, qos, message.array(), retain, null, null, null, null, null, null, null, null);
		} else {
			int messageId = m_messagesStore.nextPacketID(clientID);
			forward2Subscribers(topic, qos, message.array(), retain, messageId, null, null, null, null, null, null, null);
		}

	}

	/**
	 * Flood the subscribers with the message to notify. MessageID is optional and should only used for QoS 1 and 2
	 * */
	private void forward2Subscribers(String topic, AbstractMessage.QOSType qos, byte[] origMessage, boolean retain,
									 Integer messageID, Integer expiryInterval, Byte payloadFormatIndicator,
									 String contentType, String responseTopic, byte[] correlationData,
									 List<AbstractMessage.UserProperty> userProperties, List<Integer> subscriptionIdentifiers) {
		LOG.debug("forward2Subscribers republishing to existing subscribers that matches the topic {}", topic);
		if (LOG.isDebugEnabled()) {
			LOG.debug("content <{}>", DebugUtils.payload2Str(origMessage));
			LOG.debug("subscription tree {}", subscriptions.dumpTree());
		}
		for (final Subscription sub : subscriptions.matches(topic)) {
			if (qos.ordinal() > sub.getRequestedQos().ordinal()) {
				qos = sub.getRequestedQos();
			}

			LOG.debug("Broker republishing to client <{}> topic <{}> qos <{}>, active {}", sub.getClientId(), sub.getTopicFilter(), qos, sub.isActive());
			byte[] message = new byte[origMessage.length];
			System.arraycopy(origMessage, 0, message, 0, origMessage.length);
			List<Integer> outboundSubIds = subscriptionIdentifiers;
			Integer subId = sub.getSubscriptionIdentifier();
			if (subId != null) {
				outboundSubIds = new java.util.ArrayList<>();
				outboundSubIds.add(subId);
			}
			if (qos == AbstractMessage.QOSType.MOST_ONE && sub.isActive()) {
				//QoS 0
				//forwardPublishQoS0(sub.getClientId(), topic, qos, message, false);
				sendPublish(sub.getClientId(), topic, qos, message, false, null, expiryInterval,
						payloadFormatIndicator, contentType, responseTopic, correlationData, userProperties, outboundSubIds);
			} else {
				//QoS 1 or 2
				//if the target subscription is not clean session and is not connected => store it
				if (!sub.isCleanSession() && !sub.isActive()) {
					//clone the event with matching clientID
					PublishEvent newPublishEvt = new PublishEvent(topic, qos, message, retain, sub.getClientId(), messageID != null ? messageID : 0);
					newPublishEvt.setExpiryIntervalSeconds(expiryInterval);
					newPublishEvt.setPayloadFormatIndicator(payloadFormatIndicator);
					newPublishEvt.setContentType(contentType);
					newPublishEvt.setResponseTopic(responseTopic);
					newPublishEvt.setCorrelationData(correlationData);
					newPublishEvt.setUserProperties(userProperties);
					newPublishEvt.setSubscriptionIdentifiers(outboundSubIds);
					if (newPublishEvt.isExpired()) {
						continue;
					}
					m_messagesStore.storePublishForFuture(newPublishEvt);
				} else {
					//TODO also QoS 1 has to be stored in Flight Zone
					//if QoS 2 then store it in temp memory
					if (qos == AbstractMessage.QOSType.EXACTLY_ONCE) {
						PublishEvent newPublishEvt = new PublishEvent(topic, qos, message, retain, sub.getClientId(), messageID != null ? messageID : 0);
						newPublishEvt.setExpiryIntervalSeconds(expiryInterval);
						newPublishEvt.setPayloadFormatIndicator(payloadFormatIndicator);
						newPublishEvt.setContentType(contentType);
						newPublishEvt.setResponseTopic(responseTopic);
						newPublishEvt.setCorrelationData(correlationData);
						newPublishEvt.setUserProperties(userProperties);
						newPublishEvt.setSubscriptionIdentifiers(outboundSubIds);
						if (newPublishEvt.isExpired()) {
							continue;
						}
						m_messagesStore.addInFlight(newPublishEvt, sub.getClientId(), messageID);
					}
					//publish
					if (sub.isActive()) {
						int messageId = m_messagesStore.nextPacketID(sub.getClientId());
						sendPublish(sub.getClientId(), topic, qos, message, false, messageId, expiryInterval,
								payloadFormatIndicator, contentType, responseTopic, correlationData, userProperties, outboundSubIds);
					}
				}
			}
		}
	}

	@SuppressWarnings("unused")
	private void sendPublish(String clientId, String topic, AbstractMessage.QOSType qos, byte[] message, boolean retained, Integer messageID) {
		sendPublish(clientId, topic, qos, message, retained, messageID, null, null, null, null, null, null, null);
	}

	@SuppressWarnings("unused")
	private void sendPublish(String clientId, String topic, AbstractMessage.QOSType qos, byte[] message, boolean retained, Integer messageID, Integer expirySeconds) {
		sendPublish(clientId, topic, qos, message, retained, messageID, expirySeconds, null, null, null, null, null, null);
	}

	private void sendPublish(String clientId, String topic, AbstractMessage.QOSType qos, byte[] message, boolean retained,
							 Integer messageID, Integer expirySeconds, Byte payloadFormatIndicator, String contentType,
							 String responseTopic, byte[] correlationData, List<AbstractMessage.UserProperty> userProperties,
							 List<Integer> subscriptionIdentifiers) {
		LOG.debug("sendPublish invoked clientId <{}> on topic <{}> QoS {} retained {} messageID {}", clientId, topic, qos, retained, messageID);
		ServerChannel channel = m_clientIDs.get(clientId).getSession();
		if (qos != AbstractMessage.QOSType.MOST_ONE && !acquireInFlightSlot(channel, clientId)) {
			queuePending(clientId, topic, qos, message, retained, messageID, expirySeconds,
					payloadFormatIndicator, contentType, responseTopic, correlationData, userProperties, subscriptionIdentifiers);
			return;
		}
		if (!checkOutboundMaxPacketSize(channel, topic, qos, message, retained, messageID, expirySeconds,
				payloadFormatIndicator, contentType, responseTopic, correlationData, userProperties, subscriptionIdentifiers)) {
			releaseInFlightSlot(clientId, qos);
			return;
		}
		PublishMessage pubMessage = new PublishMessage();
		pubMessage.setRetainFlag(retained);
		pubMessage.setTopicName(topic);
		pubMessage.setQos(qos);
		pubMessage.setPayload(message);
		pubMessage.setMessageExpiryInterval(expirySeconds);
		pubMessage.setPayloadFormatIndicator(payloadFormatIndicator);
		pubMessage.setContentType(contentType);
		pubMessage.setResponseTopic(responseTopic);
		pubMessage.setCorrelationData(correlationData);
		pubMessage.setUserProperties(userProperties);
		pubMessage.setSubscriptionIdentifiers(subscriptionIdentifiers);

		LOG.info("send publish message to <{}> on topic <{}>", clientId, topic);
		if (LOG.isDebugEnabled()) {
			LOG.debug("content <{}>", DebugUtils.payload2Str(message));
		}
		//set the PacketIdentifier only for QoS > 0
		if (pubMessage.getQos() != AbstractMessage.QOSType.MOST_ONE) {
			pubMessage.setMessageID(messageID);
		} else {
			if (messageID != null) {
				throw new RuntimeException("Internal bad error, trying to forwardPublish a QoS 0 message with PacketIdentifier: " + messageID);
			}
		}

		if (m_clientIDs == null) {
			throw new RuntimeException("Internal bad error, found m_clientIDs to null while it should be initialized, somewhere it's overwritten!!");
		}
		LOG.debug("clientIDs are {}", m_clientIDs);
		if (m_clientIDs.get(clientId) == null) {
			throw new RuntimeException(String.format("Can't find a ConnectionDescriptor for client <%s> in cache <%s>", clientId, m_clientIDs));
		}
		LOG.debug("Session for clientId {} is {}", clientId, m_clientIDs.get(clientId).getSession());
		disruptorPublish(new OutputMessagingEvent(channel, pubMessage));
	}

	private void sendPubRec(String clientID, int messageID) {
		LOG.trace("PUB <--PUBREC-- SRV sendPubRec invoked for clientID {} with messageID {}", clientID, messageID);
		PubRecMessage pubRecMessage = new PubRecMessage();
		pubRecMessage.setMessageID(messageID);
		disruptorPublish(new OutputMessagingEvent(m_clientIDs.get(clientID).getSession(), pubRecMessage));
	}

	private void sendPubAck(PubAckEvent evt) {
		LOG.trace("sendPubAck invoked");

		String clientId = evt.getClientID();

		PubAckMessage pubAckMessage = new PubAckMessage();
		pubAckMessage.setMessageID(evt.getMessageId());

		try {
			if (m_clientIDs == null) {
				throw new RuntimeException("Internal bad error, found m_clientIDs to null while it should be initialized, somewhere it's overwritten!!");
			}
			LOG.debug("clientIDs are {}", m_clientIDs);
			if (m_clientIDs.get(clientId) == null) {
				throw new RuntimeException(String.format("Can't find a ConnectionDescriptor for client %s in cache %s", clientId, m_clientIDs));
			}
			disruptorPublish(new OutputMessagingEvent(m_clientIDs.get(clientId).getSession(), pubAckMessage));
		} catch (Throwable t) {
			LOG.error(null, t);
		}
	}

	private boolean acquireInFlightSlot(ServerChannel session, String clientId) {
		Object receiveMaxAttr = session.getAttribute(Constants.ATTR_RECEIVE_MAXIMUM);
		if (!(receiveMaxAttr instanceof Integer)) {
			return true;
		}
		int receiveMax = (Integer) receiveMaxAttr;
		if (receiveMax <= 0) {
			return true;
		}
		int current = inflightCounts.getOrDefault(clientId, 0);
		if (current >= receiveMax) {
			return false;
		}
		inflightCounts.put(clientId, current + 1);
		return true;
	}

	private void releaseInFlightSlot(String clientId, AbstractMessage.QOSType qos) {
		if (qos == AbstractMessage.QOSType.MOST_ONE) {
			return;
		}
		int current = inflightCounts.getOrDefault(clientId, 0);
		if (current > 0) {
			inflightCounts.put(clientId, current - 1);
		}
		flushPending(clientId);
	}

	private void queuePending(String clientId, String topic, AbstractMessage.QOSType qos, byte[] message, boolean retained,
							  Integer messageID, Integer expirySeconds, Byte payloadFormatIndicator, String contentType,
							  String responseTopic, byte[] correlationData, List<AbstractMessage.UserProperty> userProperties,
							  List<Integer> subscriptionIdentifiers) {
		java.util.ArrayDeque<PendingPublish> queue = pendingPublishes.get(clientId);
		if (queue == null) {
			queue = new java.util.ArrayDeque<>();
			pendingPublishes.put(clientId, queue);
		}
		queue.add(new PendingPublish(clientId, topic, qos, message, retained, messageID, expirySeconds,
				payloadFormatIndicator, contentType, responseTopic, correlationData, userProperties, subscriptionIdentifiers));
	}

	private void flushPending(String clientId) {
		java.util.ArrayDeque<PendingPublish> queue = pendingPublishes.get(clientId);
		if (queue == null || queue.isEmpty()) {
			return;
		}
		ServerChannel channel = m_clientIDs.get(clientId) != null ? m_clientIDs.get(clientId).getSession() : null;
		if (channel == null) {
			return;
		}
		while (!queue.isEmpty()) {
			PendingPublish pending = queue.peek();
			if (pending.qos != AbstractMessage.QOSType.MOST_ONE && !acquireInFlightSlot(channel, clientId)) {
				return;
			}
			if (!checkOutboundMaxPacketSize(channel, pending.topic, pending.qos, pending.message, pending.retained,
					pending.messageID, pending.expirySeconds, pending.payloadFormatIndicator, pending.contentType,
					pending.responseTopic, pending.correlationData, pending.userProperties, pending.subscriptionIdentifiers)) {
				releaseInFlightSlot(clientId, pending.qos);
				queue.poll();
				continue;
			}
			queue.poll();
			PublishMessage pubMessage = new PublishMessage();
			pubMessage.setRetainFlag(pending.retained);
			pubMessage.setTopicName(pending.topic);
			pubMessage.setQos(pending.qos);
			pubMessage.setPayload(pending.message);
			pubMessage.setMessageExpiryInterval(pending.expirySeconds);
			pubMessage.setPayloadFormatIndicator(pending.payloadFormatIndicator);
			pubMessage.setContentType(pending.contentType);
			pubMessage.setResponseTopic(pending.responseTopic);
			pubMessage.setCorrelationData(pending.correlationData);
			pubMessage.setUserProperties(pending.userProperties);
			pubMessage.setSubscriptionIdentifiers(pending.subscriptionIdentifiers);
			if (pubMessage.getQos() != AbstractMessage.QOSType.MOST_ONE) {
				pubMessage.setMessageID(pending.messageID);
			}
			disruptorPublish(new OutputMessagingEvent(channel, pubMessage));
		}
	}

	private boolean checkOutboundMaxPacketSize(ServerChannel session, String topic, AbstractMessage.QOSType qos, byte[] message,
											   boolean retained, Integer messageID, Integer expirySeconds,
											   Byte payloadFormatIndicator, String contentType, String responseTopic, byte[] correlationData,
											   List<AbstractMessage.UserProperty> userProperties, List<Integer> subscriptionIdentifiers) {
		Object maxAttr = session.getAttribute(Constants.ATTR_CLIENT_MAX_PACKET_SIZE);
		if (!(maxAttr instanceof Integer)) {
			return true;
		}
		int maxSize = (Integer) maxAttr;
		if (maxSize <= 0) {
			return true;
		}
		int propsLength = 0;
		int protoVersion = getProtocolVersion(session);
		if (protoVersion == MQTTProtocol.VERSION_5_0) {
			if (expirySeconds != null) {
				propsLength += 1 + 4;
			}
			if (payloadFormatIndicator != null) {
				propsLength += 1 + 1;
			}
			if (contentType != null) {
				int len = contentType.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
				propsLength += 1 + 2 + len;
			}
			if (responseTopic != null) {
				int len = responseTopic.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
				propsLength += 1 + 2 + len;
			}
			if (correlationData != null) {
				propsLength += 1 + 2 + correlationData.length;
			}
			if (userProperties != null && !userProperties.isEmpty()) {
				for (AbstractMessage.UserProperty prop : userProperties) {
					int keyLen = prop.getKey() != null ? prop.getKey().getBytes(java.nio.charset.StandardCharsets.UTF_8).length : 0;
					int valueLen = prop.getValue() != null ? prop.getValue().getBytes(java.nio.charset.StandardCharsets.UTF_8).length : 0;
					propsLength += 1 + 2 + keyLen + 2 + valueLen;
				}
			}
			if (subscriptionIdentifiers != null && !subscriptionIdentifiers.isEmpty()) {
				for (Integer subId : subscriptionIdentifiers) {
					if (subId != null) {
						propsLength += 1 + MQTTProtocol.numBytesToEncode(subId);
					}
				}
			}
		}
		int topicLength = topic != null ? topic.getBytes(java.nio.charset.StandardCharsets.UTF_8).length : 0;
		int variableHeader = 2 + topicLength + (qos == AbstractMessage.QOSType.MOST_ONE ? 0 : 2);
		if (protoVersion == MQTTProtocol.VERSION_5_0) {
			variableHeader += MQTTProtocol.numBytesToEncode(propsLength) + propsLength;
		}
		int remainingLength = variableHeader + message.length;
		int totalSize = 1 + MQTTProtocol.numBytesToEncode(remainingLength) + remainingLength;
		return totalSize <= maxSize;
	}

	private long computeExpiryAt(Integer expiryInterval) {
		if (expiryInterval == null) {
			return -1;
		}
		if (expiryInterval <= 0) {
			return 0;
		}
		return System.currentTimeMillis() + (expiryInterval * 1000L);
	}

	private Integer computeRemainingExpirySeconds(long expiryAt) {
		if (expiryAt == 0) {
			return 0;
		}
		if (expiryAt < 0) {
			return null;
		}
		long remainingMs = expiryAt - System.currentTimeMillis();
		if (remainingMs <= 0) {
			return 0;
		}
		long seconds = remainingMs / 1000L;
		if (seconds <= 0) {
			return 1;
		}
		return (int) Math.min(Integer.MAX_VALUE, seconds);
	}

	/**
	 * Second phase of a publish QoS2 protocol, sent by publisher to the broker. Search the stored message and publish to all interested subscribers.
	 */
	@MQTTMessage(message = PubRelMessage.class)
	void processPubRel(ServerChannel session, PubRelMessage msg) {
		String clientID = (String) session.getAttribute(Constants.ATTR_CLIENTID);
		int messageID = msg.getMessageID();
		LOG.debug("PUB --PUBREL--> SRV processPubRel invoked for clientID {} ad messageID {}", clientID, messageID);
		String publishKey = String.format("%s%d", clientID, messageID);
		PublishEvent evt = m_messagesStore.retrieveQoS2Message(publishKey);
		if (evt == null) {
			sendPubComp(clientID, messageID);
			return;
		}
		if (evt.isExpired()) {
			m_messagesStore.removeQoS2Message(publishKey);
			sendPubComp(clientID, messageID);
			return;
		}

		final String topic = evt.getTopic();
		final AbstractMessage.QOSType qos = evt.getQos();

		forward2Subscribers(topic, qos, evt.getMessage(), evt.isRetain(), evt.getMessageID(), null,
				evt.getPayloadFormatIndicator(), evt.getContentType(), evt.getResponseTopic(), evt.getCorrelationData(),
				evt.getUserProperties(), evt.getSubscriptionIdentifiers());

		m_messagesStore.removeQoS2Message(publishKey);

		if (evt.isRetain()) {
			m_messagesStore.storeRetained(topic, evt.getMessage(), qos, evt.getExpiryAt(),
					evt.getPayloadFormatIndicator(), evt.getContentType(), evt.getResponseTopic(), evt.getCorrelationData(),
					evt.getUserProperties());
		}

		sendPubComp(clientID, messageID);
	}

	private void sendPubComp(String clientID, int messageID) {
		LOG.debug("PUB <--PUBCOMP-- SRV sendPubComp invoked for clientID {} ad messageID {}", clientID, messageID);
		PubCompMessage pubCompMessage = new PubCompMessage();
		pubCompMessage.setMessageID(messageID);

		disruptorPublish(new OutputMessagingEvent(m_clientIDs.get(clientID).getSession(), pubCompMessage));
	}

	@MQTTMessage(message = PubRecMessage.class)
	void processPubRec(ServerChannel session, PubRecMessage msg) {
		String clientID = (String) session.getAttribute(Constants.ATTR_CLIENTID);
		int messageID = msg.getMessageID();
		//once received a PUBREC reply with a PUBREL(messageID)
		LOG.debug("\t\tSRV <--PUBREC-- SUB processPubRec invoked for clientID {} ad messageID {}", clientID, messageID);
		PubRelMessage pubRelMessage = new PubRelMessage();
		pubRelMessage.setMessageID(messageID);
		pubRelMessage.setQos(AbstractMessage.QOSType.LEAST_ONE);

		session.write(pubRelMessage);
	}

	@MQTTMessage(message = PubCompMessage.class)
	void processPubComp(ServerChannel session, PubCompMessage msg) {
		String clientID = (String) session.getAttribute(Constants.ATTR_CLIENTID);
		int messageID = msg.getMessageID();
		LOG.debug("\t\tSRV <--PUBCOMP-- SUB processPubComp invoked for clientID {} ad messageID {}", clientID, messageID);
		//once received the PUBCOMP then remove the message from the temp memory
		m_messagesStore.cleanInFlight(clientID, messageID);
		releaseInFlightSlot(clientID, AbstractMessage.QOSType.EXACTLY_ONCE);
	}

	@MQTTMessage(message = DisconnectMessage.class)
	void processDisconnect(ServerChannel session, DisconnectMessage msg) throws InterruptedException {
		String clientID = (String) session.getAttribute(Constants.ATTR_CLIENTID);
		boolean cleanSession = (Boolean) session.getAttribute(Constants.ATTR_CLEAN_SESSION);
		int sessionExpiry = getSessionExpirySeconds(session);
		if (cleanSession || sessionExpiry == 0) {
			//cleanup topic subscriptions
			cleanSession(clientID);
		} else if (sessionExpiry > 0) {
			scheduleSessionExpiry(clientID, sessionExpiry);
		}
		m_clientIDs.remove(clientID);
		session.close(true);

		//de-activate the subscriptions for this ClientID
		subscriptions.deactivate(clientID);
		//cleanup the will store
		m_willStore.remove(clientID);

		LOG.info("DISCONNECT client <{}> with clean session {}", clientID, cleanSession);
	}

	void processConnectionLost(LostConnectionEvent evt) {
		String clientID = evt.clientID;
		if (m_clientIDs.containsKey(clientID)) {
			if (!m_clientIDs.get(clientID).getSession().equals(evt.session)) {
				LOG.info("Received a lost connection with client <{}> for a not matching session", clientID);
				return;
			}
		}

		//If already removed a disconnect message was already processed for this clientID
		if (m_clientIDs.remove(clientID) != null) {

			//de-activate the subscriptions for this ClientID
			subscriptions.deactivate(clientID);
			LOG.info("Lost connection with client <{}>", clientID);
			int sessionExpiry = getSessionExpirySeconds(evt.session);
			if (sessionExpiry == 0) {
				cleanSession(clientID);
			} else if (sessionExpiry > 0) {
				scheduleSessionExpiry(clientID, sessionExpiry);
			}
		}
		//publish the Will message (if any) for the clientID
		if (m_willStore.containsKey(clientID)) {
			WillMessage will = m_willStore.get(clientID);
			long delaySeconds = will.getDelaySeconds();
			if (delaySeconds > 0) {
				scheduleWillPublish(clientID, will, delaySeconds);
			} else {
				forwardPublishWill(will, clientID);
				m_willStore.remove(clientID);
			}
		}
	}

	/**
	 * Remove the clientID from topic subscription, if not previously subscribed, doesn't reply any error
	 */
	@MQTTMessage(message = UnsubscribeMessage.class)
	void processUnsubscribe(ServerChannel session, UnsubscribeMessage msg) {
		List<String> topics = msg.topicFilters();
		int messageID = msg.getMessageID();
		String clientID = (String) session.getAttribute(Constants.ATTR_CLIENTID);
		LOG.debug("UNSUBSCRIBE subscription on topics {} for clientID <{}>", topics, clientID);

		for (String topic : topics) {
			subscriptions.removeSubscription(topic, clientID);
		}
		//ack the client
		UnsubAckMessage ackMessage = new UnsubAckMessage();
		ackMessage.setMessageID(messageID);
		int protoVersion = getProtocolVersion(session);
		if (protoVersion == MQTTProtocol.VERSION_5_0) {
			for (int i = 0; i < topics.size(); i++) {
				ackMessage.addReasonCode((byte) 0x00);
			}
		}

		LOG.info("replying with UnsubAck to MSG ID {}", messageID);
		session.write(ackMessage);
	}

	private int getProtocolVersion(ServerChannel session) {
		Object versionAttr = session.getAttribute(MQTTDecoder.PROTOCOL_VERSION);
		return versionAttr instanceof Integer ? (Integer) versionAttr : MQTTProtocol.VERSION_3_1_1;
	}

	private int getSessionExpirySeconds(ServerChannel session) {
		int protoVersion = getProtocolVersion(session);
		if (protoVersion != MQTTProtocol.VERSION_5_0) {
			return -1;
		}
		Object expiryAttr = session.getAttribute(Constants.ATTR_SESSION_EXPIRY);
		if (expiryAttr instanceof Integer) {
			return (Integer) expiryAttr;
		}
		return -1;
	}

	private void scheduleWillPublish(final String clientID, final WillMessage will, long delaySeconds) {
		cancelWillFuture(clientID);
		ScheduledFuture<?> future = willExecutor.schedule(new Runnable() {
			@Override
			public void run() {
				if (m_clientIDs.containsKey(clientID)) {
					return;
				}
				forwardPublishWill(will, clientID);
				m_willStore.remove(clientID);
				cancelWillFuture(clientID);
			}
		}, delaySeconds, TimeUnit.SECONDS);
		m_willFutures.put(clientID, future);
	}

	private void cancelWillFuture(String clientID) {
		ScheduledFuture<?> future = m_willFutures.remove(clientID);
		if (future != null) {
			future.cancel(false);
		}
	}

	private void scheduleSessionExpiry(final String clientID, long delaySeconds) {
		cancelSessionExpiry(clientID);
		ScheduledFuture<?> future = willExecutor.schedule(new Runnable() {
			@Override
			public void run() {
				if (m_clientIDs.containsKey(clientID)) {
					return;
				}
				cleanSession(clientID);
				cancelSessionExpiry(clientID);
			}
		}, delaySeconds, TimeUnit.SECONDS);
		sessionExpiryFutures.put(clientID, future);
	}

	private void cancelSessionExpiry(String clientID) {
		ScheduledFuture<?> future = sessionExpiryFutures.remove(clientID);
		if (future != null) {
			future.cancel(false);
		}
	}

	void shutdown() {
		willExecutor.shutdown();
	}

	@MQTTMessage(message = SubscribeMessage.class)
	void processSubscribe(ServerChannel session, SubscribeMessage msg) {
		String clientID = (String) session.getAttribute(Constants.ATTR_CLIENTID);
		boolean cleanSession = (Boolean) session.getAttribute(Constants.ATTR_CLEAN_SESSION);
		LOG.debug("SUBSCRIBE client <{}> packetID {}", clientID, msg.getMessageID());

		for (SubscribeMessage.Couple req : msg.subscriptions()) {
			AbstractMessage.QOSType qos = AbstractMessage.QOSType.values()[req.getQos()];
			Subscription newSubscription = new Subscription(clientID, req.getTopicFilter(), qos, cleanSession);
			newSubscription.setSubscriptionIdentifier(msg.getSubscriptionIdentifier());
			subscribeSingleTopic(newSubscription, req.getTopicFilter());
		}

		//ack the client
		SubAckMessage ackMessage = new SubAckMessage();
		ackMessage.setMessageID(msg.getMessageID());

		//reply with requested qos
		for (SubscribeMessage.Couple req : msg.subscriptions()) {
			AbstractMessage.QOSType qos = AbstractMessage.QOSType.values()[req.getQos()];
			ackMessage.addType(qos);
		}

		LOG.debug("SUBACK for packetID {}", msg.getMessageID());
		session.write(ackMessage);
	}

	private void subscribeSingleTopic(Subscription newSubscription, final String topic) {
		LOG.info("<{}> subscribed to topic <{}> with QoS {}", newSubscription.getClientId(), topic, AbstractMessage.QOSType.formatQoS(newSubscription.getRequestedQos()));
		String clientID = newSubscription.getClientId();
		m_sessionsStore.addNewSubscription(newSubscription, clientID);
		subscriptions.add(newSubscription);

		//scans retained messages to be published to the new subscription
		Collection<IMessagesStore.StoredMessage> messages = m_messagesStore.searchMatching(new IMatchingCondition() {
			public boolean match(String key) {
				return SubscriptionsStore.matchTopics(key, topic);
			}
		});

		for (IMessagesStore.StoredMessage storedMsg : messages) {
			//fire the as retained the message
			LOG.debug("send publish message for topic {}", topic);
			//forwardPublishQoS0(newSubscription.getClientId(), storedMsg.getTopic(), storedMsg.getQos(), storedMsg.getPayload(), true);
			Integer packetID = storedMsg.getQos() == QOSType.MOST_ONE ? null : m_messagesStore.nextPacketID(newSubscription.getClientId());
			Integer expirySeconds = computeRemainingExpirySeconds(storedMsg.getExpiryAt());
			sendPublish(newSubscription.getClientId(), storedMsg.getTopic(), storedMsg.getQos(), storedMsg.getPayload(),
					true, packetID, expirySeconds, storedMsg.getPayloadFormatIndicator(), storedMsg.getContentType(),
					storedMsg.getResponseTopic(), storedMsg.getCorrelationData(), storedMsg.getUserProperties(),
					newSubscription.getSubscriptionIdentifier() != null
							? java.util.Collections.singletonList(newSubscription.getSubscriptionIdentifier())
							: null);
		}
	}

	private void disruptorPublish(OutputMessagingEvent msgEvent) {
		LOG.debug("disruptorPublish publishing event on output {}", msgEvent);
		long sequence = m_ringBuffer.next();
		ValueEvent event = m_ringBuffer.get(sequence);

		event.setEvent(msgEvent);

		m_ringBuffer.publish(sequence);
	}

	public void onEvent(ValueEvent t, long l, boolean bln) throws Exception {
		MessagingEvent evt = t.getEvent();
		//It's always of type OutputMessagingEvent
		OutputMessagingEvent outEvent = (OutputMessagingEvent) evt;
		LOG.debug("Output event, sending {}", outEvent.getMessage());
		outEvent.getChannel().write(outEvent.getMessage());
	}

}
