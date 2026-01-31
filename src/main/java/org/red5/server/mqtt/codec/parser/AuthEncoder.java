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
package org.red5.server.mqtt.codec.parser;

import org.apache.mina.core.buffer.IoBuffer;
import org.apache.mina.core.session.IoSession;
import org.eclipse.moquette.proto.messages.AuthMessage;
import org.red5.server.mqtt.codec.MQTTDecoder;
import org.red5.server.mqtt.codec.MQTTProtocol;
import org.red5.server.mqtt.codec.exception.CorruptedFrameException;

/**
 * AUTH encoder.
 */
public class AuthEncoder extends DemuxEncoder<AuthMessage> {

	@Override
	public IoBuffer encode(IoSession session, AuthMessage message) throws CorruptedFrameException {
		Object protoVersionAttr = session.getAttribute(MQTTDecoder.PROTOCOL_VERSION);
		int protoVersion = protoVersionAttr instanceof Integer ? (Integer) protoVersionAttr : MQTTProtocol.VERSION_3_1_1;
		if (protoVersion != MQTTProtocol.VERSION_5_0) {
			throw new CorruptedFrameException("AUTH is only valid for MQTT 5.0");
		}

		IoBuffer props = IoBuffer.allocate(8).setAutoExpand(true);
		int propsLength = 0;
		if (message.getAuthMethod() != null) {
			byte[] encoded = MQTTProtocol.encodeString(message.getAuthMethod());
			propsLength += 1 + encoded.length;
			props.put((byte) 0x15);
			props.put(encoded);
		}
		if (message.getAuthData() != null) {
			propsLength += 1 + 2 + message.getAuthData().length;
			props.put((byte) 0x16);
			props.putShort((short) message.getAuthData().length);
			props.put(message.getAuthData());
		}
		if (message.getReasonString() != null) {
			byte[] encoded = MQTTProtocol.encodeString(message.getReasonString());
			propsLength += 1 + encoded.length;
			props.put((byte) 0x1F);
			props.put(encoded);
		}
		if (!message.getUserProperties().isEmpty()) {
			for (org.eclipse.moquette.proto.messages.AbstractMessage.UserProperty prop : message.getUserProperties()) {
				propsLength += 1 + MQTTProtocol.encodeString(prop.getKey()).length + MQTTProtocol.encodeString(prop.getValue()).length;
				props.put((byte) 0x26);
				props.put(MQTTProtocol.encodeString(prop.getKey()));
				props.put(MQTTProtocol.encodeString(prop.getValue()));
			}
		}
		props.flip();

		int variableHeaderLength = 1 + MQTTProtocol.numBytesToEncode(propsLength) + propsLength;
		IoBuffer out = IoBuffer.allocate(2 + variableHeaderLength).setAutoExpand(true);
		out.put((byte) (org.eclipse.moquette.proto.messages.AbstractMessage.AUTH << 4));
		out.put(MQTTProtocol.encodeRemainingLength(variableHeaderLength));
		out.put(message.getReasonCode());
		out.put(MQTTProtocol.encodeRemainingLength(propsLength));
		if (propsLength > 0) {
			out.put(props);
		}
		out.flip();
		return out;
	}
}
