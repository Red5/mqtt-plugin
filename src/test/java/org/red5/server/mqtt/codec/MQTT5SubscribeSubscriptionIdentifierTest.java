package org.red5.server.mqtt.codec;

import org.apache.mina.core.buffer.IoBuffer;
import org.apache.mina.core.session.DummySession;
import org.apache.mina.filter.codec.ProtocolDecoderOutput;
import org.eclipse.moquette.proto.messages.SubscribeMessage;
import org.junit.Assert;
import org.junit.Test;
import org.red5.server.mqtt.codec.parser.SubscribeDecoder;
import org.red5.server.mqtt.codec.parser.SubscribeEncoder;

import java.util.ArrayList;
import java.util.List;

public class MQTT5SubscribeSubscriptionIdentifierTest {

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
	public void subscribeRoundTripWithSubscriptionIdentifier() throws Exception {
		DummySession session = new DummySession();
		session.setAttribute(MQTTDecoder.PROTOCOL_VERSION, (int) MQTTProtocol.VERSION_5_0);

		SubscribeMessage message = new SubscribeMessage();
		message.setMessageID(15);
		message.setSubscriptionIdentifier(123);
		message.addSubscription(new SubscribeMessage.Couple((byte) 1, "sensors/+/temp"));

		SubscribeEncoder encoder = new SubscribeEncoder();
		IoBuffer encoded = encoder.encode(session, message);

		CollectingDecoderOutput out = new CollectingDecoderOutput();
		SubscribeDecoder decoder = new SubscribeDecoder();
		encoded.mark();
		decoder.decode(session, encoded, out);

		SubscribeMessage decoded = (SubscribeMessage) out.first();
		Assert.assertNotNull(decoded);
		Assert.assertEquals(Integer.valueOf(123), decoded.getSubscriptionIdentifier());
		Assert.assertEquals(1, decoded.subscriptions().size());
		Assert.assertEquals("sensors/+/temp", decoded.subscriptions().get(0).getTopicFilter());
		Assert.assertEquals(1, decoded.subscriptions().get(0).getQos());
	}
}
