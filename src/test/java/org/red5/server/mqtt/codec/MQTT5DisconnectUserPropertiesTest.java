package org.red5.server.mqtt.codec;

import org.apache.mina.core.buffer.IoBuffer;
import org.apache.mina.core.session.DummySession;
import org.apache.mina.filter.codec.ProtocolDecoderOutput;
import org.eclipse.moquette.proto.messages.DisconnectMessage;
import org.junit.Assert;
import org.junit.Test;
import org.red5.server.mqtt.codec.parser.DisconnectDecoder;
import org.red5.server.mqtt.codec.parser.DisconnectEncoder;

import java.util.ArrayList;
import java.util.List;

public class MQTT5DisconnectUserPropertiesTest {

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
	public void disconnectRoundTripWithUserProperties() throws Exception {
		DummySession session = new DummySession();
		session.setAttribute(MQTTDecoder.PROTOCOL_VERSION, (int) MQTTProtocol.VERSION_5_0);

		DisconnectMessage message = new DisconnectMessage();
		message.setReasonCode(DisconnectMessage.NORMAL_DISCONNECTION);
		message.addUserProperty("reason", "idle-timeout");

		DisconnectEncoder encoder = new DisconnectEncoder();
		IoBuffer encoded = encoder.encode(session, message);

		CollectingDecoderOutput out = new CollectingDecoderOutput();
		DisconnectDecoder decoder = new DisconnectDecoder();
		encoded.mark();
		decoder.decode(session, encoded, out);

		DisconnectMessage decoded = (DisconnectMessage) out.first();
		Assert.assertNotNull(decoded);
		Assert.assertEquals(1, decoded.getUserProperties().size());
		Assert.assertEquals("reason", decoded.getUserProperties().get(0).getKey());
		Assert.assertEquals("idle-timeout", decoded.getUserProperties().get(0).getValue());
	}
}
