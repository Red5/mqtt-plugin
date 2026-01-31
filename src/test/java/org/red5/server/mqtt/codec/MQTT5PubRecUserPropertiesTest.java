package org.red5.server.mqtt.codec;

import org.apache.mina.core.buffer.IoBuffer;
import org.apache.mina.core.session.DummySession;
import org.apache.mina.filter.codec.ProtocolDecoderOutput;
import org.eclipse.moquette.proto.messages.PubRecMessage;
import org.junit.Assert;
import org.junit.Test;
import org.red5.server.mqtt.codec.parser.PubRecDecoder;
import org.red5.server.mqtt.codec.parser.PubRecEncoder;

import java.util.ArrayList;
import java.util.List;

public class MQTT5PubRecUserPropertiesTest {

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
	public void pubRecRoundTripWithReasonStringAndUserProperties() throws Exception {
		DummySession session = new DummySession();
		session.setAttribute(MQTTDecoder.PROTOCOL_VERSION, (int) MQTTProtocol.VERSION_5_0);

		PubRecMessage message = new PubRecMessage();
		message.setMessageID(11);
		message.setReasonString("accepted");
		message.addUserProperty("trace", "pubrec-1");

		PubRecEncoder encoder = new PubRecEncoder();
		IoBuffer encoded = encoder.encode(session, message);

		CollectingDecoderOutput out = new CollectingDecoderOutput();
		PubRecDecoder decoder = new PubRecDecoder();
		encoded.mark();
		decoder.decode(session, encoded, out);

		PubRecMessage decoded = (PubRecMessage) out.first();
		Assert.assertNotNull(decoded);
		Assert.assertEquals(Byte.valueOf((byte) 0x00), decoded.getReasonCode());
		Assert.assertEquals("accepted", decoded.getReasonString());
		Assert.assertEquals(1, decoded.getUserProperties().size());
		Assert.assertEquals("trace", decoded.getUserProperties().get(0).getKey());
		Assert.assertEquals("pubrec-1", decoded.getUserProperties().get(0).getValue());
	}
}
