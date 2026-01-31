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
import org.eclipse.moquette.proto.messages.UnsubAckMessage;
import org.red5.server.mqtt.codec.MQTTDecoder;
import org.red5.server.mqtt.codec.MQTTProtocol;
import org.red5.server.mqtt.codec.exception.CorruptedFrameException;

/**
 * UnsubAck encoder.
 * 
 * @author andrea
 * @author Paul Gregoire
 */
public class UnsubAckEncoder extends DemuxEncoder<UnsubAckMessage> {

	@Override
	public IoBuffer encode(IoSession session, UnsubAckMessage message) throws CorruptedFrameException {
		Object protoVersionAttr = session.getAttribute(MQTTDecoder.PROTOCOL_VERSION);
		int protoVersion = protoVersionAttr instanceof Integer ? (Integer) protoVersionAttr : MQTTProtocol.VERSION_3_1_1;
		if (protoVersion == MQTTProtocol.VERSION_5_0) {
			int reasonCount = message.reasonCodes().isEmpty() ? 1 : message.reasonCodes().size();
			int propsLength = 0;
			if (message.getReasonString() != null) {
				propsLength += 1 + MQTTProtocol.encodeString(message.getReasonString()).length;
			}
			if (!message.getUserProperties().isEmpty()) {
				for (AbstractMessage.UserProperty prop : message.getUserProperties()) {
					propsLength += 1 + MQTTProtocol.encodeString(prop.getKey()).length + MQTTProtocol.encodeString(prop.getValue()).length;
				}
			}
			int remainingLength = 2 + MQTTProtocol.numBytesToEncode(propsLength) + propsLength + reasonCount;
			IoBuffer out = IoBuffer.allocate(6 + reasonCount + propsLength).setAutoExpand(true);
			out.put((byte) (AbstractMessage.UNSUBACK << 4));
			out.put(MQTTProtocol.encodeRemainingLength(remainingLength));
			out.putShort((short) message.getMessageID());
			out.put(MQTTProtocol.encodeRemainingLength(propsLength));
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
			if (message.reasonCodes().isEmpty()) {
				out.put((byte) 0x00);
			} else {
				for (Byte code : message.reasonCodes()) {
					out.put(code);
				}
			}
			out.flip();
			return out;
		}
		IoBuffer out = IoBuffer.allocate(4);
		out.put((byte) (AbstractMessage.UNSUBACK << 4));
		out.put(MQTTProtocol.encodeRemainingLength(2));
		out.putShort((short) message.getMessageID());
		out.flip();
		return out;
    }
}
