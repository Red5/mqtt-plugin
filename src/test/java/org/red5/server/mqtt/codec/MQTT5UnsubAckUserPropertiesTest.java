package org.red5.server.mqtt.codec;

import org.apache.mina.core.buffer.IoBuffer;
import org.apache.mina.core.session.DummySession;
import org.apache.mina.filter.codec.ProtocolDecoderOutput;
import org.eclipse.moquette.proto.messages.UnsubAckMessage;
import org.junit.Assert;
import org.junit.Test;
import org.red5.server.mqtt.codec.parser.UnsubAckDecoder;
import org.red5.server.mqtt.codec.parser.UnsubAckEncoder;

import java.util.ArrayList;
import java.util.List;

public class MQTT5UnsubAckUserPropertiesTest {

	private static final class CollectingDecoderOutput implements ProtocolDecoderOutput {
		private final List<Object> messages = new ArrayList<>();

		@Override
		public void write(Object message) {
			messages.add(message);
		}

		@Override
		public void flush(org.apache.mina.core.filterchain.IoFilter.NextFilter nextFilter,
						  org.apache.mina.core.session.IoSession session) {
		}

		private Object first() {
			return messages.isEmpty() ? null : messages.get(0);
		}
	}

	@Test
	public void unsubAckRoundTripWithUserProperties() throws Exception {
		DummySession session = new DummySession();
		session.setAttribute(MQTTDecoder.PROTOCOL_VERSION, (int) MQTTProtocol.VERSION_5_0);

		UnsubAckMessage message = new UnsubAckMessage();
		message.setMessageID(9);
		message.addReasonCode((byte) 0x00);
		message.setReasonString("removed");
		message.addUserProperty("trace", "unsuback-1");

		UnsubAckEncoder encoder = new UnsubAckEncoder();
		IoBuffer encoded = encoder.encode(session, message);

		CollectingDecoderOutput out = new CollectingDecoderOutput();
		UnsubAckDecoder decoder = new UnsubAckDecoder();
		encoded.mark();
		decoder.decode(session, encoded, out);

		UnsubAckMessage decoded = (UnsubAckMessage) out.first();
		Assert.assertNotNull(decoded);
		Assert.assertEquals("removed", decoded.getReasonString());
		Assert.assertEquals(1, decoded.getUserProperties().size());
		Assert.assertEquals("trace", decoded.getUserProperties().get(0).getKey());
		Assert.assertEquals("unsuback-1", decoded.getUserProperties().get(0).getValue());
	}
}
