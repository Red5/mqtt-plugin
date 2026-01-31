package org.red5.server.mqtt.codec;

import org.apache.mina.core.buffer.IoBuffer;
import org.apache.mina.core.session.DummySession;
import org.apache.mina.filter.codec.ProtocolDecoderOutput;
import org.eclipse.moquette.proto.messages.ConnAckMessage;
import org.junit.Assert;
import org.junit.Test;
import org.red5.server.mqtt.codec.parser.ConnAckDecoder;
import org.red5.server.mqtt.codec.parser.ConnAckEncoder;

import java.util.ArrayList;
import java.util.List;

public class MQTT5ConnAckUserPropertiesTest {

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
	public void connAckRoundTripWithUserProperties() throws Exception {
		DummySession session = new DummySession();
		session.setAttribute(MQTTDecoder.PROTOCOL_VERSION, (int) MQTTProtocol.VERSION_5_0);

		ConnAckMessage message = new ConnAckMessage();
		message.setReturnCode(ConnAckMessage.CONNECTION_ACCEPTED);
		message.setReasonString("ok");
		message.addUserProperty("trace", "connack-1");

		ConnAckEncoder encoder = new ConnAckEncoder();
		IoBuffer encoded = encoder.encode(session, message);

		CollectingDecoderOutput out = new CollectingDecoderOutput();
		ConnAckDecoder decoder = new ConnAckDecoder();
		encoded.mark();
		decoder.decode(session, encoded, out);

		ConnAckMessage decoded = (ConnAckMessage) out.first();
		Assert.assertNotNull(decoded);
		Assert.assertEquals("ok", decoded.getReasonString());
		Assert.assertEquals(1, decoded.getUserProperties().size());
		Assert.assertEquals("trace", decoded.getUserProperties().get(0).getKey());
		Assert.assertEquals("connack-1", decoded.getUserProperties().get(0).getValue());
	}
}
