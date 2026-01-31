package org.red5.server.mqtt.codec.parser;

import org.apache.mina.core.buffer.IoBuffer;
import org.apache.mina.core.session.IoSession;
import org.apache.mina.filter.codec.ProtocolDecoderOutput;
import org.eclipse.moquette.proto.messages.ConnAckMessage;
import org.red5.server.mqtt.codec.MQTTDecoder;
import org.red5.server.mqtt.codec.MQTTProtocol;

/**
 * Connect ACK decoder.
 *
 * @author andrea
 * @author Paul Gregoire
 */
public class ConnAckDecoder extends DemuxDecoder {

	@Override
	public void decode(IoSession session, IoBuffer in, ProtocolDecoderOutput out) throws Exception {
		in.reset();
		//Common decoding part
		ConnAckMessage message = new ConnAckMessage();
		if (!decodeCommonHeader(message, 0x00, in)) {
			in.reset();
			return;
		}
		// skip reserved byte
		in.skip(1);

		//read  return code
		message.setReturnCode(in.get());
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
					case 0x11: // session expiry interval
						message.setSessionExpiryInterval((int) MQTTProtocol.readUnsignedInt(in));
						break;
					case 0x21: // receive maximum
						message.setReceiveMaximum(in.getUnsignedShort());
						break;
					case 0x24: // maximum qos
						if (in.remaining() < 1) {
							in.reset();
							return;
						}
						message.setMaximumQoS((int) (in.get() & 0xFF));
						break;
					case 0x25: // retain available
						if (in.remaining() < 1) {
							in.reset();
							return;
						}
						message.setRetainAvailable((in.get() & 0xFF) == 1);
						break;
					case 0x27: // maximum packet size
						message.setMaximumPacketSize((int) MQTTProtocol.readUnsignedInt(in));
						break;
					case 0x22: // topic alias maximum
						message.setTopicAliasMaximum(in.getUnsignedShort());
						break;
					case 0x28: // wildcard subscription available
						if (in.remaining() < 1) {
							in.reset();
							return;
						}
						message.setWildcardSubscriptionAvailable((in.get() & 0xFF) == 1);
						break;
					case 0x29: // subscription identifier available
						if (in.remaining() < 1) {
							in.reset();
							return;
						}
						message.setSubscriptionIdentifierAvailable((in.get() & 0xFF) == 1);
						break;
					case 0x2A: // shared subscription available
						if (in.remaining() < 1) {
							in.reset();
							return;
						}
						message.setSharedSubscriptionAvailable((in.get() & 0xFF) == 1);
						break;
					case 0x13: // server keep alive
						message.setServerKeepAlive(in.getUnsignedShort());
						break;
					case 0x12: { // assigned client identifier
						String assigned = MQTTProtocol.decodeString(in);
						if (assigned == null) {
							in.reset();
							return;
						}
						message.setAssignedClientIdentifier(assigned);
						break;
					}
					case 0x1A: { // response info
						String info = MQTTProtocol.decodeString(in);
						if (info == null) {
							in.reset();
							return;
						}
						message.setResponseInformation(info);
						break;
					}
					case 0x1C: { // server reference
						String reference = MQTTProtocol.decodeString(in);
						if (reference == null) {
							in.reset();
							return;
						}
						message.setServerReference(reference);
						break;
					}
					case 0x1F: { // reason string
						String reason = MQTTProtocol.decodeString(in);
						if (reason == null) {
							in.reset();
							return;
						}
						message.setReasonString(reason);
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
					default:
						MQTTProtocol.skipProperty(in, propertyId);
						break;
				}
			}
		}
		out.write(message);
	}

}
