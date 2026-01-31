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
import org.eclipse.moquette.proto.messages.DisconnectMessage;
import org.red5.server.mqtt.codec.MQTTDecoder;
import org.red5.server.mqtt.codec.MQTTProtocol;
import org.red5.server.mqtt.codec.exception.CorruptedFrameException;

/**
 * Disconnect encoder.
 * 
 * @author andrea
 * @author Paul Gregoire
 */
public class DisconnectEncoder extends DemuxEncoder<DisconnectMessage> {

    @Override
	public IoBuffer encode(IoSession session, DisconnectMessage message) throws CorruptedFrameException {
    	Object protoVersionAttr = session.getAttribute(MQTTDecoder.PROTOCOL_VERSION);
		int protoVersion = protoVersionAttr instanceof Integer ? (Integer) protoVersionAttr : MQTTProtocol.VERSION_3_1_1;
		if (protoVersion != MQTTProtocol.VERSION_5_0) {
			IoBuffer out = IoBuffer.allocate(2);
			out.put((byte) (AbstractMessage.DISCONNECT << 4));
			out.put((byte) 0);
			out.flip();
			return out;
		}

		int propsLength = 0;
		byte[] reasonEncoded = null;
		if (message.getReasonString() != null) {
			reasonEncoded = MQTTProtocol.encodeString(message.getReasonString());
			propsLength += 1 + reasonEncoded.length;
		}
		if (!message.getUserProperties().isEmpty()) {
			for (org.eclipse.moquette.proto.messages.AbstractMessage.UserProperty prop : message.getUserProperties()) {
				propsLength += 1 + MQTTProtocol.encodeString(prop.getKey()).length + MQTTProtocol.encodeString(prop.getValue()).length;
			}
		}
		boolean includeReasonCode = message.getReasonCode() != DisconnectMessage.NORMAL_DISCONNECTION || propsLength > 0;
		int variableHeaderLength = includeReasonCode ? (1 + MQTTProtocol.numBytesToEncode(propsLength) + propsLength) : 0;
		IoBuffer out = IoBuffer.allocate(2 + variableHeaderLength).setAutoExpand(true);
		out.put((byte) (AbstractMessage.DISCONNECT << 4));
		out.put(MQTTProtocol.encodeRemainingLength(variableHeaderLength));
		if (includeReasonCode) {
			out.put(message.getReasonCode());
			out.put(MQTTProtocol.encodeRemainingLength(propsLength));
			if (propsLength > 0) {
				if (reasonEncoded != null) {
					out.put((byte) 0x1F);
					out.put(reasonEncoded);
				}
				if (!message.getUserProperties().isEmpty()) {
					for (org.eclipse.moquette.proto.messages.AbstractMessage.UserProperty prop : message.getUserProperties()) {
						out.put((byte) 0x26);
						out.put(MQTTProtocol.encodeString(prop.getKey()));
						out.put(MQTTProtocol.encodeString(prop.getValue()));
					}
				}
			}
		}
		out.flip();
		return out;
    }
    
}
