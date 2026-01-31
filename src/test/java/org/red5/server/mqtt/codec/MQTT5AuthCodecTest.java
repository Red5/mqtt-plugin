package org.red5.server.mqtt.codec;

import org.apache.mina.core.buffer.IoBuffer;
import org.apache.mina.core.session.DummySession;
import org.apache.mina.filter.codec.ProtocolDecoderOutput;
import org.eclipse.moquette.proto.messages.AuthMessage;
import org.junit.Assert;
import org.junit.Test;
import org.red5.server.mqtt.codec.parser.AuthDecoder;
import org.red5.server.mqtt.codec.parser.AuthEncoder;

import java.util.ArrayList;
import java.util.List;

public class MQTT5AuthCodecTest {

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
	public void authEncodeDecodeRoundTrip() throws Exception {
		DummySession session = new DummySession();
		session.setAttribute(MQTTDecoder.PROTOCOL_VERSION, (int) MQTTProtocol.VERSION_5_0);

		AuthMessage auth = new AuthMessage();
		auth.setReasonCode(AuthMessage.CONTINUE_AUTHENTICATION);
		auth.setAuthMethod("scram-sha-256");
		auth.setAuthData(new byte[] { 0x01, 0x02, 0x03 });
		auth.setReasonString("continue");

		AuthEncoder encoder = new AuthEncoder();
		IoBuffer encoded = encoder.encode(session, auth);

		CollectingDecoderOutput out = new CollectingDecoderOutput();
		AuthDecoder decoder = new AuthDecoder();
		encoded.mark();
		decoder.decode(session, encoded, out);

		AuthMessage decoded = (AuthMessage) out.first();
		Assert.assertNotNull(decoded);
		Assert.assertEquals(AuthMessage.CONTINUE_AUTHENTICATION, decoded.getReasonCode());
		Assert.assertEquals("scram-sha-256", decoded.getAuthMethod());
		Assert.assertArrayEquals(new byte[] { 0x01, 0x02, 0x03 }, decoded.getAuthData());
		Assert.assertEquals("continue", decoded.getReasonString());
	}
}
