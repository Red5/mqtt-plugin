package org.red5.server.mqtt.codec;

import org.apache.mina.core.buffer.IoBuffer;
import org.apache.mina.core.session.DummySession;
import org.apache.mina.filter.codec.ProtocolDecoderOutput;
import org.eclipse.moquette.proto.messages.UnsubscribeMessage;
import org.junit.Assert;
import org.junit.Test;
import org.red5.server.mqtt.codec.parser.UnsubscribeDecoder;
import org.red5.server.mqtt.codec.parser.UnsubscribeEncoder;

import java.util.ArrayList;
import java.util.List;

public class MQTT5UnsubscribeUserPropertiesTest {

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
	public void unsubscribeRoundTripWithUserProperties() throws Exception {
		DummySession session = new DummySession();
		session.setAttribute(MQTTDecoder.PROTOCOL_VERSION, (int) MQTTProtocol.VERSION_5_0);

		UnsubscribeMessage message = new UnsubscribeMessage();
		message.setQos(org.eclipse.moquette.proto.messages.AbstractMessage.QOSType.LEAST_ONE);
		message.setMessageID(5);
		message.addTopicFilter("alerts/#");
		message.addUserProperty("trace", "unsub-1");

		UnsubscribeEncoder encoder = new UnsubscribeEncoder();
		IoBuffer encoded = encoder.encode(session, message);

		CollectingDecoderOutput out = new CollectingDecoderOutput();
		UnsubscribeDecoder decoder = new UnsubscribeDecoder();
		encoded.mark();
		decoder.decode(session, encoded, out);

		UnsubscribeMessage decoded = (UnsubscribeMessage) out.first();
		Assert.assertNotNull(decoded);
		Assert.assertEquals(1, decoded.getUserProperties().size());
		Assert.assertEquals("trace", decoded.getUserProperties().get(0).getKey());
		Assert.assertEquals("unsub-1", decoded.getUserProperties().get(0).getValue());
	}
}
