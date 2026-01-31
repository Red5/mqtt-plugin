package org.red5.server.mqtt.codec;

import org.apache.mina.core.buffer.IoBuffer;
import org.apache.mina.core.session.DummySession;
import org.apache.mina.filter.codec.ProtocolDecoderOutput;
import org.eclipse.moquette.proto.messages.AbstractMessage;
import org.eclipse.moquette.proto.messages.PublishMessage;
import org.junit.Assert;
import org.junit.Test;
import org.red5.server.mqtt.codec.parser.PublishDecoder;
import org.red5.server.mqtt.codec.parser.PublishEncoder;

import java.util.ArrayList;
import java.util.List;

public class MQTT5PublishSubscriptionIdentifierTest {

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
	public void publishRoundTripWithSubscriptionIdentifiers() throws Exception {
		DummySession session = new DummySession();
		session.setAttribute(MQTTDecoder.PROTOCOL_VERSION, (int) MQTTProtocol.VERSION_5_0);

		PublishMessage message = new PublishMessage();
		message.setTopicName("sensor/1");
		message.setQos(AbstractMessage.QOSType.MOST_ONE);
		message.setPayload("payload".getBytes("UTF-8"));
		message.addSubscriptionIdentifier(77);
		message.addSubscriptionIdentifier(88);

		PublishEncoder encoder = new PublishEncoder();
		IoBuffer encoded = encoder.encode(session, message);

		CollectingDecoderOutput out = new CollectingDecoderOutput();
		PublishDecoder decoder = new PublishDecoder();
		encoded.mark();
		decoder.decode(session, encoded, out);

		PublishMessage decoded = (PublishMessage) out.first();
		Assert.assertNotNull(decoded);
		Assert.assertEquals(2, decoded.getSubscriptionIdentifiers().size());
		Assert.assertEquals(Integer.valueOf(77), decoded.getSubscriptionIdentifiers().get(0));
		Assert.assertEquals(Integer.valueOf(88), decoded.getSubscriptionIdentifiers().get(1));
	}
}
