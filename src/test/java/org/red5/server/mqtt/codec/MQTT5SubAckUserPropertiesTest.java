package org.red5.server.mqtt.codec;

import org.apache.mina.core.buffer.IoBuffer;
import org.apache.mina.core.session.DummySession;
import org.apache.mina.filter.codec.ProtocolDecoderOutput;
import org.eclipse.moquette.proto.messages.AbstractMessage;
import org.eclipse.moquette.proto.messages.SubAckMessage;
import org.junit.Assert;
import org.junit.Test;
import org.red5.server.mqtt.codec.parser.SubAckDecoder;
import org.red5.server.mqtt.codec.parser.SubAckEncoder;

import java.util.ArrayList;
import java.util.List;

public class MQTT5SubAckUserPropertiesTest {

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
	public void subAckRoundTripWithReasonStringAndUserProperties() throws Exception {
		DummySession session = new DummySession();
		session.setAttribute(MQTTDecoder.PROTOCOL_VERSION, (int) MQTTProtocol.VERSION_5_0);

		SubAckMessage message = new SubAckMessage();
		message.setMessageID(14);
		message.addType(AbstractMessage.QOSType.LEAST_ONE);
		message.setReasonString("granted");
		message.addUserProperty("trace", "suback-1");

		SubAckEncoder encoder = new SubAckEncoder();
		IoBuffer encoded = encoder.encode(session, message);

		CollectingDecoderOutput out = new CollectingDecoderOutput();
		SubAckDecoder decoder = new SubAckDecoder();
		encoded.mark();
		decoder.decode(session, encoded, out);

		SubAckMessage decoded = (SubAckMessage) out.first();
		Assert.assertNotNull(decoded);
		Assert.assertEquals("granted", decoded.getReasonString());
		Assert.assertEquals(1, decoded.getUserProperties().size());
		Assert.assertEquals("trace", decoded.getUserProperties().get(0).getKey());
		Assert.assertEquals("suback-1", decoded.getUserProperties().get(0).getValue());
		Assert.assertEquals(1, decoded.types().size());
		Assert.assertEquals(AbstractMessage.QOSType.LEAST_ONE, decoded.types().get(0));
	}
}
