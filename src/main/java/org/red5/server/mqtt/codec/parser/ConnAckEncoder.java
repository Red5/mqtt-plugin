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
import org.eclipse.moquette.proto.messages.AbstractMessage;
import org.eclipse.moquette.proto.messages.ConnAckMessage;
import org.red5.server.mqtt.codec.MQTTDecoder;
import org.red5.server.mqtt.codec.MQTTProtocol;
import org.red5.server.mqtt.codec.exception.CorruptedFrameException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 *
 * @author andrea
 */
public class ConnAckEncoder extends DemuxEncoder<ConnAckMessage> {

	private static final Logger log = LoggerFactory.getLogger(ConnAckEncoder.class);

	@Override
	public IoBuffer encode(IoSession session, ConnAckMessage message) throws CorruptedFrameException {
		log.trace("CONACK - return code: {} qos: {}", message.getReturnCode(), message.getQos());		
		IoBuffer out = IoBuffer.allocate(5).setAutoExpand(true);
		Object protoVersionAttr = session.getAttribute(MQTTDecoder.PROTOCOL_VERSION);
		int protoVersion = protoVersionAttr instanceof Integer ? (Integer) protoVersionAttr : MQTTProtocol.VERSION_3_1_1;
		out.put((byte) (AbstractMessage.CONNACK << 4));
		if (protoVersion == MQTTProtocol.VERSION_5_0) {
			int propsLength = 0;
			if (message.getSessionExpiryInterval() != null) {
				propsLength += 1 + 4;
			}
			if (message.getReceiveMaximum() != null) {
				propsLength += 1 + 2;
			}
			if (message.getMaximumQoS() != null) {
				propsLength += 1 + 1;
			}
			if (message.getRetainAvailable() != null) {
				propsLength += 1 + 1;
			}
			if (message.getMaximumPacketSize() != null) {
				propsLength += 1 + 4;
			}
			if (message.getTopicAliasMaximum() != null) {
				propsLength += 1 + 2;
			}
			if (message.getWildcardSubscriptionAvailable() != null) {
				propsLength += 1 + 1;
			}
			if (message.getSubscriptionIdentifierAvailable() != null) {
				propsLength += 1 + 1;
			}
			if (message.getSharedSubscriptionAvailable() != null) {
				propsLength += 1 + 1;
			}
			if (message.getServerKeepAlive() != null) {
				propsLength += 1 + 2;
			}
			if (message.getAssignedClientIdentifier() != null) {
				propsLength += 1 + MQTTProtocol.encodeString(message.getAssignedClientIdentifier()).length;
			}
			if (message.getResponseInformation() != null) {
				propsLength += 1 + MQTTProtocol.encodeString(message.getResponseInformation()).length;
			}
			if (message.getServerReference() != null) {
				propsLength += 1 + MQTTProtocol.encodeString(message.getServerReference()).length;
			}
			if (message.getReasonString() != null) {
				propsLength += 1 + MQTTProtocol.encodeString(message.getReasonString()).length;
			}
			if (!message.getUserProperties().isEmpty()) {
				for (AbstractMessage.UserProperty prop : message.getUserProperties()) {
					propsLength += 1 + MQTTProtocol.encodeString(prop.getKey()).length + MQTTProtocol.encodeString(prop.getValue()).length;
				}
			}
			out.put(MQTTProtocol.encodeRemainingLength(2 + MQTTProtocol.numBytesToEncode(propsLength) + propsLength));
			out.put((byte) (message.isSessionPresent() ? 0x01 : 0x00));
			out.put(message.getReturnCode());
			out.put(MQTTProtocol.encodeRemainingLength(propsLength));
			if (message.getSessionExpiryInterval() != null) {
				out.put((byte) 0x11);
				out.putInt(message.getSessionExpiryInterval());
			}
			if (message.getReceiveMaximum() != null) {
				out.put((byte) 0x21);
				out.putShort(message.getReceiveMaximum().shortValue());
			}
			if (message.getMaximumQoS() != null) {
				out.put((byte) 0x24);
				out.put(message.getMaximumQoS().byteValue());
			}
			if (message.getRetainAvailable() != null) {
				out.put((byte) 0x25);
				out.put((byte) (message.getRetainAvailable() ? 1 : 0));
			}
			if (message.getMaximumPacketSize() != null) {
				out.put((byte) 0x27);
				out.putInt(message.getMaximumPacketSize());
			}
			if (message.getTopicAliasMaximum() != null) {
				out.put((byte) 0x22);
				out.putShort(message.getTopicAliasMaximum().shortValue());
			}
			if (message.getWildcardSubscriptionAvailable() != null) {
				out.put((byte) 0x28);
				out.put((byte) (message.getWildcardSubscriptionAvailable() ? 1 : 0));
			}
			if (message.getSubscriptionIdentifierAvailable() != null) {
				out.put((byte) 0x29);
				out.put((byte) (message.getSubscriptionIdentifierAvailable() ? 1 : 0));
			}
			if (message.getSharedSubscriptionAvailable() != null) {
				out.put((byte) 0x2A);
				out.put((byte) (message.getSharedSubscriptionAvailable() ? 1 : 0));
			}
			if (message.getServerKeepAlive() != null) {
				out.put((byte) 0x13);
				out.putShort(message.getServerKeepAlive().shortValue());
			}
			if (message.getAssignedClientIdentifier() != null) {
				out.put((byte) 0x12);
				out.put(MQTTProtocol.encodeString(message.getAssignedClientIdentifier()));
			}
			if (message.getResponseInformation() != null) {
				out.put((byte) 0x1A);
				out.put(MQTTProtocol.encodeString(message.getResponseInformation()));
			}
			if (message.getServerReference() != null) {
				out.put((byte) 0x1C);
				out.put(MQTTProtocol.encodeString(message.getServerReference()));
			}
			if (message.getReasonString() != null) {
				out.put((byte) 0x1F);
				out.put(MQTTProtocol.encodeString(message.getReasonString()));
			}
			if (!message.getUserProperties().isEmpty()) {
				for (AbstractMessage.UserProperty prop : message.getUserProperties()) {
					out.put((byte) 0x26);
					out.put(MQTTProtocol.encodeString(prop.getKey()));
					out.put(MQTTProtocol.encodeString(prop.getValue()));
				}
			}
		} else {
			out.put(MQTTProtocol.encodeRemainingLength(2));
			out.put((byte) (message.isSessionPresent() ? 0x01 : 0x00));
			out.put(message.getReturnCode());
		}
		out.flip();
		log.trace("Encoded CONACK: {}", out);
		return out;
	}

}
