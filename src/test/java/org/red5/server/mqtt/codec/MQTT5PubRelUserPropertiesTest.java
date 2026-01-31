package org.red5.server.mqtt.codec;

import org.apache.mina.core.buffer.IoBuffer;
import org.apache.mina.core.session.DummySession;
import org.apache.mina.filter.codec.ProtocolDecoderOutput;
import org.eclipse.moquette.proto.messages.PubRelMessage;
import org.junit.Assert;
import org.junit.Test;
import org.red5.server.mqtt.codec.parser.PubRelDecoder;
import org.red5.server.mqtt.codec.parser.PubRelEncoder;

import java.util.ArrayList;
import java.util.List;

public class MQTT5PubRelUserPropertiesTest {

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
	public void pubRelRoundTripWithReasonStringAndUserProperties() throws Exception {
		DummySession session = new DummySession();
		session.setAttribute(MQTTDecoder.PROTOCOL_VERSION, (int) MQTTProtocol.VERSION_5_0);

		PubRelMessage message = new PubRelMessage();
		message.setMessageID(12);
		message.setReasonString("pending");
		message.addUserProperty("trace", "pubrel-1");

		PubRelEncoder encoder = new PubRelEncoder();
		IoBuffer encoded = encoder.encode(session, message);

		CollectingDecoderOutput out = new CollectingDecoderOutput();
		PubRelDecoder decoder = new PubRelDecoder();
		encoded.mark();
		decoder.decode(session, encoded, out);

		PubRelMessage decoded = (PubRelMessage) out.first();
		Assert.assertNotNull(decoded);
		Assert.assertEquals(Byte.valueOf((byte) 0x00), decoded.getReasonCode());
		Assert.assertEquals("pending", decoded.getReasonString());
		Assert.assertEquals(1, decoded.getUserProperties().size());
		Assert.assertEquals("trace", decoded.getUserProperties().get(0).getKey());
		Assert.assertEquals("pubrel-1", decoded.getUserProperties().get(0).getValue());
	}
}
