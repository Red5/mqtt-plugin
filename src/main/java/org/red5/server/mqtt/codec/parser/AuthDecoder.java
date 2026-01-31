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
import org.apache.mina.filter.codec.ProtocolDecoderOutput;
import org.eclipse.moquette.proto.messages.AuthMessage;
import org.red5.server.mqtt.codec.MQTTDecoder;
import org.red5.server.mqtt.codec.MQTTProtocol;
import org.red5.server.mqtt.codec.exception.CorruptedFrameException;

/**
 * AUTH decoder.
 */
public class AuthDecoder extends DemuxDecoder {

	@Override
	public void decode(IoSession session, IoBuffer in, ProtocolDecoderOutput out) throws Exception {
		in.reset();
		AuthMessage message = new AuthMessage();
		if (!decodeCommonHeader(message, 0x00, in)) {
			in.reset();
			return;
		}
		Object protoVersionAttr = session.getAttribute(MQTTDecoder.PROTOCOL_VERSION);
		int protoVersion = protoVersionAttr instanceof Integer ? (Integer) protoVersionAttr : MQTTProtocol.VERSION_3_1_1;
		if (protoVersion != MQTTProtocol.VERSION_5_0) {
			throw new CorruptedFrameException("AUTH is only valid for MQTT 5.0");
		}
		int remainingLength = message.getRemainingLength();
		if (remainingLength == 0) {
			out.write(message);
			return;
		}
		if (in.remaining() < 1) {
			in.reset();
			return;
		}
		message.setReasonCode(in.get());
		if (remainingLength == 1) {
			out.write(message);
			return;
		}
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
				case 0x15: // authentication method
					String method = MQTTProtocol.decodeString(in);
					if (method == null) {
						in.reset();
						return;
					}
					message.setAuthMethod(method);
					break;
				case 0x16: // authentication data
					int dataLen = in.getUnsignedShort();
					if (in.remaining() < dataLen) {
						in.reset();
						return;
					}
					byte[] data = new byte[dataLen];
					in.get(data);
					message.setAuthData(data);
					break;
				case 0x1F: // reason string
					String reason = MQTTProtocol.decodeString(in);
					if (reason == null) {
						in.reset();
						return;
					}
					message.setReasonString(reason);
					break;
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
				default:
					MQTTProtocol.skipProperty(in, propertyId);
					break;
			}
		}
		out.write(message);
	}
}
