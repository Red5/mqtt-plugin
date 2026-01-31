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
package org.red5.server.mqtt.codec.parser;

import org.apache.mina.core.buffer.IoBuffer;
import org.apache.mina.core.session.IoSession;
import org.apache.mina.filter.codec.ProtocolDecoderOutput;
import org.eclipse.moquette.proto.messages.AbstractMessage;
import org.eclipse.moquette.proto.messages.PublishMessage;
import java.util.Map;

import org.red5.server.mqtt.Constants;
import org.red5.server.mqtt.codec.MQTTDecoder;
import org.red5.server.mqtt.codec.MQTTProtocol;
import org.red5.server.mqtt.codec.exception.CorruptedFrameException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Publish decoder.
 *
 * @author andrea
 * @author Paul Gregoire
 */
public class PublishDecoder extends DemuxDecoder {

	private static Logger LOG = LoggerFactory.getLogger(PublishDecoder.class);

	@Override
	public void decode(IoSession session, IoBuffer in, ProtocolDecoderOutput out) throws Exception {
		LOG.info("decode invoked with buffer {}", in);
		in.reset();
		//Common decoding part
		PublishMessage message = new PublishMessage();
		if (!decodeCommonHeader(message, in)) {
			LOG.info("decode ask for more data after {}", in);
			in.reset();
			return;
		}
		if (((int) session.getAttribute(MQTTDecoder.PROTOCOL_VERSION)) == MQTTProtocol.VERSION_3_1_1) {
			if (message.getQos() == AbstractMessage.QOSType.MOST_ONE && message.isDupFlag()) {
				//bad protocol, if QoS=0 => DUP = 0
				throw new CorruptedFrameException("Received a PUBLISH with QoS=0 & DUP = 1, MQTT 3.1.1 violation");
			}
			if (message.getQos() == AbstractMessage.QOSType.RESERVED) {
				throw new CorruptedFrameException("Received a PUBLISH with QoS flags setted 10 b11, MQTT 3.1.1 violation");
			}
		}
		int remainingLength = message.getRemainingLength();
		int varHeaderStart = in.position();
		//Topic name
		String topic = MQTTProtocol.decodeString(in);
		if (topic == null) {
			in.reset();
			return;
		}
		if (topic.contains("+") || topic.contains("#")) {
			throw new CorruptedFrameException("Received a PUBLISH with topic containting wild card chars, topic: " + topic);
		}
		message.setTopicName(topic);
		if (message.getQos() == AbstractMessage.QOSType.LEAST_ONE || message.getQos() == AbstractMessage.QOSType.EXACTLY_ONCE) {
			message.setMessageID(in.getUnsignedShort());
		}
		Object protoVersionAttr = session.getAttribute(MQTTDecoder.PROTOCOL_VERSION);
		int protoVersion = protoVersionAttr instanceof Integer ? (Integer) protoVersionAttr : MQTTProtocol.VERSION_3_1_1;
		if (protoVersion == MQTTProtocol.VERSION_5_0) {
			int propsLength = MQTTProtocol.decodeVariableByteInteger(in);
			if (propsLength == -1) {
				in.reset();
				return;
			}
			if (in.remaining() < propsLength) {
				in.reset();
				return;
			}
			int propsEnd = in.position() + propsLength;
			while (in.position() < propsEnd) {
				int propertyId = in.get() & 0xFF;
				switch (propertyId) {
					case 0x02: // message expiry interval
						message.setMessageExpiryInterval((int) MQTTProtocol.readUnsignedInt(in));
						break;
					case 0x01: // payload format indicator
						if (in.remaining() < 1) {
							in.reset();
							return;
						}
						message.setPayloadFormatIndicator((byte) (in.get() & 0xFF));
						break;
					case 0x03: { // content type
						String contentType = MQTTProtocol.decodeString(in);
						if (contentType == null) {
							in.reset();
							return;
						}
						message.setContentType(contentType);
						break;
					}
					case 0x08: { // response topic
						String responseTopic = MQTTProtocol.decodeString(in);
						if (responseTopic == null) {
							in.reset();
							return;
						}
						message.setResponseTopic(responseTopic);
						break;
					}
					case 0x09: { // correlation data
						if (in.remaining() < 2) {
							in.reset();
							return;
						}
						int dataLen = in.getUnsignedShort();
						if (in.remaining() < dataLen) {
							in.reset();
							return;
						}
						byte[] data = new byte[dataLen];
						in.get(data);
						message.setCorrelationData(data);
						break;
					}
					case 0x0B: { // subscription identifier
						int subId = MQTTProtocol.decodeVariableByteInteger(in);
						if (subId == -1) {
							in.reset();
							return;
						}
						if (subId <= 0) {
							throw new CorruptedFrameException("Malformed subscription identifier");
						}
						message.addSubscriptionIdentifier(subId);
						break;
					}
					case 0x26: { // user property
						String key = MQTTProtocol.decodeString(in);
						if (key == null) {
							in.reset();
							return;
						}
						String value = MQTTProtocol.decodeString(in);
						if (value == null) {
							in.reset();
							return;
						}
						message.addUserProperty(key, value);
						break;
					}
					case 0x23: // topic alias
						message.setTopicAlias(in.getUnsignedShort());
						break;
					default:
						MQTTProtocol.skipProperty(in, propertyId);
						break;
				}
			}
		}
		int varHeaderBytes = in.position() - varHeaderStart;
		//read the payload
		int payloadSize = remainingLength - varHeaderBytes;
		LOG.info("payload size: {}", payloadSize);
		if (in.remaining() < payloadSize) {
			in.reset();
			return;
		}
		byte[] payload = new byte[payloadSize];
		in.get(payload);
		message.setPayload(payload);
		if (protoVersion == MQTTProtocol.VERSION_5_0) {
			Integer alias = message.getTopicAlias();
			if (alias != null && alias == 0) {
				throw new CorruptedFrameException("Topic alias must be greater than 0");
			}
			Object maxAliasAttr = session.getAttribute(Constants.ATTR_TOPIC_ALIAS_MAX);
			if (alias != null && maxAliasAttr instanceof Integer) {
				int maxAlias = (Integer) maxAliasAttr;
				if (maxAlias > 0 && alias > maxAlias) {
					throw new CorruptedFrameException("Topic alias exceeds maximum: " + alias);
				}
			}
			if (message.getTopicName() == null || message.getTopicName().isEmpty()) {
				if (alias == null) {
					throw new CorruptedFrameException("Received PUBLISH with empty topic and no alias");
				}
				@SuppressWarnings("unchecked")
				Map<Integer, String> aliasMap = (Map<Integer, String>) session.getAttribute(Constants.ATTR_TOPIC_ALIAS);
				if (aliasMap == null || !aliasMap.containsKey(alias)) {
					throw new CorruptedFrameException("Unknown topic alias: " + alias);
				}
				message.setTopicName(aliasMap.get(alias));
			} else if (alias != null) {
				@SuppressWarnings("unchecked")
				Map<Integer, String> aliasMap = (Map<Integer, String>) session.getAttribute(Constants.ATTR_TOPIC_ALIAS);
				if (aliasMap == null) {
					aliasMap = new java.util.HashMap<>();
					session.setAttribute(Constants.ATTR_TOPIC_ALIAS, aliasMap);
				}
				aliasMap.put(alias, message.getTopicName());
			}
		}
		out.write(message);
	}

}
