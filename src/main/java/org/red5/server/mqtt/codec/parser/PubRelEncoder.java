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
import org.eclipse.moquette.proto.messages.PubRelMessage;
import org.red5.server.mqtt.codec.MQTTDecoder;
import org.red5.server.mqtt.codec.MQTTProtocol;
import org.red5.server.mqtt.codec.exception.CorruptedFrameException;

/**
 * PubRel encoder.
 * 
 * @author andrea
 * @author Paul Gregoire
 */
public class PubRelEncoder extends DemuxEncoder<PubRelMessage> {

	@Override
	public IoBuffer encode(IoSession session, PubRelMessage message) throws CorruptedFrameException {
		Object protoVersionAttr = session.getAttribute(MQTTDecoder.PROTOCOL_VERSION);
		int protoVersion = protoVersionAttr instanceof Integer ? (Integer) protoVersionAttr : MQTTProtocol.VERSION_3_1_1;
		if (protoVersion == MQTTProtocol.VERSION_5_0) {
			int propsLength = 0;
			if (message.getReasonString() != null) {
				propsLength += 1 + MQTTProtocol.encodeString(message.getReasonString()).length;
			}
			if (!message.getUserProperties().isEmpty()) {
				for (AbstractMessage.UserProperty prop : message.getUserProperties()) {
					propsLength += 1 + MQTTProtocol.encodeString(prop.getKey()).length + MQTTProtocol.encodeString(prop.getValue()).length;
				}
			}
			byte reasonCode = message.getReasonCode() != null ? message.getReasonCode() : (byte) 0x00;
			boolean includeReason = reasonCode != 0 || propsLength > 0;
			int remainingLength = 2 + (includeReason ? 1 + MQTTProtocol.numBytesToEncode(propsLength) + propsLength : 0);
			IoBuffer out = IoBuffer.allocate(6 + propsLength).setAutoExpand(true);
			out.put((byte) ((AbstractMessage.PUBREL << 4) | 0x02));
			out.put(MQTTProtocol.encodeRemainingLength(remainingLength));
			out.putShort((short) message.getMessageID());
			if (includeReason) {
				out.put(reasonCode);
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
			}
			out.flip();
			return out;
		} else {
			IoBuffer out = IoBuffer.allocate(4);
			out.put((byte) ((AbstractMessage.PUBREL << 4) | 0x02));
			out.put(MQTTProtocol.encodeRemainingLength(2));
			out.putShort((short) message.getMessageID());
			out.flip();
			return out;
		}
	}

}
