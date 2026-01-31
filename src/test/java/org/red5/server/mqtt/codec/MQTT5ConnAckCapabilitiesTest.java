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

public class MQTT5ConnAckCapabilitiesTest {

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
	public void connAckRoundTripWithCapabilities() throws Exception {
		DummySession session = new DummySession();
		session.setAttribute(MQTTDecoder.PROTOCOL_VERSION, (int) MQTTProtocol.VERSION_5_0);

		ConnAckMessage message = new ConnAckMessage();
		message.setReturnCode(ConnAckMessage.CONNECTION_ACCEPTED);
		message.setSessionExpiryInterval(30);
		message.setReceiveMaximum(10);
		message.setMaximumQoS(2);
		message.setRetainAvailable(true);
		message.setMaximumPacketSize(2048);
		message.setTopicAliasMaximum(5);
		message.setWildcardSubscriptionAvailable(true);
		message.setSubscriptionIdentifierAvailable(true);
		message.setSharedSubscriptionAvailable(false);
		message.setServerKeepAlive(15);
		message.setAssignedClientIdentifier("assigned-id");
		message.setResponseInformation("response-info");
		message.setServerReference("server-ref");

		ConnAckEncoder encoder = new ConnAckEncoder();
		IoBuffer encoded = encoder.encode(session, message);

		CollectingDecoderOutput out = new CollectingDecoderOutput();
		ConnAckDecoder decoder = new ConnAckDecoder();
		encoded.mark();
		decoder.decode(session, encoded, out);

		ConnAckMessage decoded = (ConnAckMessage) out.first();
		Assert.assertNotNull(decoded);
		Assert.assertEquals(Integer.valueOf(30), decoded.getSessionExpiryInterval());
		Assert.assertEquals(Integer.valueOf(10), decoded.getReceiveMaximum());
		Assert.assertEquals(Integer.valueOf(2), decoded.getMaximumQoS());
		Assert.assertEquals(Boolean.TRUE, decoded.getRetainAvailable());
		Assert.assertEquals(Integer.valueOf(2048), decoded.getMaximumPacketSize());
		Assert.assertEquals(Integer.valueOf(5), decoded.getTopicAliasMaximum());
		Assert.assertEquals(Boolean.TRUE, decoded.getWildcardSubscriptionAvailable());
		Assert.assertEquals(Boolean.TRUE, decoded.getSubscriptionIdentifierAvailable());
		Assert.assertEquals(Boolean.FALSE, decoded.getSharedSubscriptionAvailable());
		Assert.assertEquals(Integer.valueOf(15), decoded.getServerKeepAlive());
		Assert.assertEquals("assigned-id", decoded.getAssignedClientIdentifier());
		Assert.assertEquals("response-info", decoded.getResponseInformation());
		Assert.assertEquals("server-ref", decoded.getServerReference());
	}
}
