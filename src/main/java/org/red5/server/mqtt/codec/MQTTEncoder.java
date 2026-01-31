/*
 * RED5 Open Source Flash Server - https://github.com/red5
 * 
 * Copyright 2006-2015 by respective authors (see below). All rights reserved.
 * 
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * 
 * http://www.apache.org/licenses/LICENSE-2.0
 * 
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.red5.server.mqtt.codec;

import java.util.HashMap;
import java.util.Map;

import org.apache.mina.core.buffer.IoBuffer;
import org.apache.mina.core.session.IoSession;
import org.apache.mina.filter.codec.ProtocolEncoderAdapter;
import org.apache.mina.filter.codec.ProtocolEncoderOutput;
import org.eclipse.moquette.proto.messages.AbstractMessage;
import org.eclipse.moquette.proto.messages.AuthMessage;
import org.eclipse.moquette.proto.messages.ConnAckMessage;
import org.eclipse.moquette.proto.messages.ConnectMessage;
import org.eclipse.moquette.proto.messages.DisconnectMessage;
import org.eclipse.moquette.proto.messages.PingReqMessage;
import org.eclipse.moquette.proto.messages.PingRespMessage;
import org.eclipse.moquette.proto.messages.PubAckMessage;
import org.eclipse.moquette.proto.messages.PubCompMessage;
import org.eclipse.moquette.proto.messages.PubRecMessage;
import org.eclipse.moquette.proto.messages.PubRelMessage;
import org.eclipse.moquette.proto.messages.PublishMessage;
import org.eclipse.moquette.proto.messages.SubAckMessage;
import org.eclipse.moquette.proto.messages.SubscribeMessage;
import org.eclipse.moquette.proto.messages.UnsubAckMessage;
import org.eclipse.moquette.proto.messages.UnsubscribeMessage;
import org.red5.server.mqtt.codec.exception.CorruptedFrameException;
import org.red5.server.mqtt.codec.parser.AuthEncoder;
import org.red5.server.mqtt.codec.parser.ConnAckEncoder;
import org.red5.server.mqtt.codec.parser.ConnectEncoder;
import org.red5.server.mqtt.codec.parser.DemuxEncoder;
import org.red5.server.mqtt.codec.parser.DisconnectEncoder;
import org.red5.server.mqtt.codec.parser.PingReqEncoder;
import org.red5.server.mqtt.codec.parser.PingRespEncoder;
import org.red5.server.mqtt.codec.parser.PubAckEncoder;
import org.red5.server.mqtt.codec.parser.PubCompEncoder;
import org.red5.server.mqtt.codec.parser.PubRecEncoder;
import org.red5.server.mqtt.codec.parser.PubRelEncoder;
import org.red5.server.mqtt.codec.parser.PublishEncoder;
import org.red5.server.mqtt.codec.parser.SubAckEncoder;
import org.red5.server.mqtt.codec.parser.SubscribeEncoder;
import org.red5.server.mqtt.codec.parser.UnsubAckEncoder;
import org.red5.server.mqtt.codec.parser.UnsubscribeEncoder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Encodes MQTT data.
 * 
 * @author Paul Gregoire
 */
public class MQTTEncoder extends ProtocolEncoderAdapter {

	private static final Logger log = LoggerFactory.getLogger(MQTTEncoder.class);
    
    private final Map<Byte, EncoderEntry<? extends AbstractMessage>> encoderMap = new HashMap<>();
    
	public MQTTEncoder() {
		register(AbstractMessage.CONNECT, ConnectMessage.class, new ConnectEncoder());
        register(AbstractMessage.CONNACK, ConnAckMessage.class, new ConnAckEncoder());
        register(AbstractMessage.PUBLISH, PublishMessage.class, new PublishEncoder());
        register(AbstractMessage.PUBACK, PubAckMessage.class, new PubAckEncoder());
        register(AbstractMessage.SUBSCRIBE, SubscribeMessage.class, new SubscribeEncoder());
        register(AbstractMessage.SUBACK, SubAckMessage.class, new SubAckEncoder());
        register(AbstractMessage.UNSUBSCRIBE, UnsubscribeMessage.class, new UnsubscribeEncoder());
        register(AbstractMessage.DISCONNECT, DisconnectMessage.class, new DisconnectEncoder());
        register(AbstractMessage.PINGREQ, PingReqMessage.class, new PingReqEncoder());
        register(AbstractMessage.PINGRESP, PingRespMessage.class, new PingRespEncoder());
        register(AbstractMessage.UNSUBACK, UnsubAckMessage.class, new UnsubAckEncoder());
        register(AbstractMessage.PUBCOMP, PubCompMessage.class, new PubCompEncoder());
        register(AbstractMessage.PUBREC, PubRecMessage.class, new PubRecEncoder());
        register(AbstractMessage.PUBREL, PubRelMessage.class, new PubRelEncoder());
        register(AbstractMessage.AUTH, AuthMessage.class, new AuthEncoder());
     }

    private <T extends AbstractMessage> void register(byte messageType, Class<T> type, DemuxEncoder<T> encoder) {
        encoderMap.put(messageType, new EncoderEntry<>(type, encoder));
    }

    private static final class EncoderEntry<T extends AbstractMessage> {
        private final Class<T> type;
        private final DemuxEncoder<T> encoder;

        private EncoderEntry(Class<T> type, DemuxEncoder<T> encoder) {
            this.type = type;
            this.encoder = encoder;
        }
    }

    private static <T extends AbstractMessage> IoBuffer encodeMessage(EncoderEntry<T> entry, IoSession session, AbstractMessage msg)
            throws CorruptedFrameException {
        T typedMessage = entry.type.cast(msg);
        return entry.encoder.encode(session, typedMessage);
    }

    @Override
	public void encode(IoSession session, Object message, ProtocolEncoderOutput out) throws Exception {
		AbstractMessage msg = (AbstractMessage) message;
        EncoderEntry<? extends AbstractMessage> entry = encoderMap.get(msg.getMessageType());
        if (entry != null) {
            IoBuffer bb = encodeMessage(entry, session, msg);
            Object maxAttr = session.getAttribute(org.red5.server.mqtt.Constants.ATTR_CLIENT_MAX_PACKET_SIZE);
            if (maxAttr instanceof Integer) {
                int maxPacketSize = (Integer) maxAttr;
                if (maxPacketSize > 0 && bb.remaining() > maxPacketSize) {
                    log.warn("Dropping outbound packet size {} > client maximum {}", bb.remaining(), maxPacketSize);
                    return;
                }
            }
            out.write(bb);
            out.flush();
        } else {
            throw new CorruptedFrameException("Can't find any suitable decoder for message type: " + msg.getMessageType());
        }
	}

}
