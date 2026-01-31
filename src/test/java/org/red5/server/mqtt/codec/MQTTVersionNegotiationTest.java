package org.red5.server.mqtt.codec;

import java.util.ArrayList;
import java.util.List;

import org.apache.mina.core.buffer.IoBuffer;
import org.apache.mina.core.filterchain.IoFilter.NextFilter;
import org.apache.mina.core.session.DummySession;
import org.apache.mina.filter.codec.ProtocolDecoderOutput;
import org.eclipse.moquette.proto.messages.ConnAckMessage;
import org.eclipse.moquette.proto.messages.ConnectMessage;
import org.eclipse.moquette.proto.messages.SubscribeMessage;
import org.junit.Assert;
import org.junit.Test;
import org.red5.server.mqtt.codec.parser.ConnAckEncoder;
import org.red5.server.mqtt.codec.parser.ConnectDecoder;
import org.red5.server.mqtt.codec.parser.SubscribeDecoder;

public class MQTTVersionNegotiationTest {

	private static final class CollectingDecoderOutput implements ProtocolDecoderOutput {

		private final List<Object> messages = new ArrayList<>();

		@Override
		public void write(Object message) {
			messages.add(message);
		}

		@Override
		public void flush(NextFilter nextFilter, org.apache.mina.core.session.IoSession session) {
		}

		private Object first() {
			return messages.isEmpty() ? null : messages.get(0);
		}
	}

	@Test
	public void decodeConnect311SetsProtocolVersion() throws Exception {
		IoBuffer buffer = buildConnectBuffer(MQTTProtocol.VERSION_3_1_1, "cid");
		DummySession session = new DummySession();
		CollectingDecoderOutput out = new CollectingDecoderOutput();

		ConnectDecoder decoder = new ConnectDecoder();
		buffer.mark();
		decoder.decode(session, buffer, out);

		ConnectMessage msg = (ConnectMessage) out.first();
		Assert.assertNotNull(msg);
		Assert.assertEquals(MQTTProtocol.VERSION_3_1_1, msg.getProcotolVersion());
		Assert.assertEquals((int) MQTTProtocol.VERSION_3_1_1, ((Integer) session.getAttribute(MQTTDecoder.PROTOCOL_VERSION)).intValue());
	}

	@Test
	public void decodeConnect50SetsProtocolVersion() throws Exception {
		IoBuffer buffer = buildConnectBuffer(MQTTProtocol.VERSION_5_0, "cid");
		DummySession session = new DummySession();
		CollectingDecoderOutput out = new CollectingDecoderOutput();

		ConnectDecoder decoder = new ConnectDecoder();
		buffer.mark();
		decoder.decode(session, buffer, out);

		ConnectMessage msg = (ConnectMessage) out.first();
		Assert.assertNotNull(msg);
		Assert.assertEquals(MQTTProtocol.VERSION_5_0, msg.getProcotolVersion());
		Assert.assertEquals((int) MQTTProtocol.VERSION_5_0, ((Integer) session.getAttribute(MQTTDecoder.PROTOCOL_VERSION)).intValue());
	}

	@Test
	public void connAckEncoderEmitsV5PropertiesLength() throws Exception {
		DummySession session = new DummySession();
		session.setAttribute(MQTTDecoder.PROTOCOL_VERSION, (int) MQTTProtocol.VERSION_5_0);
		ConnAckMessage message = new ConnAckMessage();
		message.setReturnCode(ConnAckMessage.CONNECTION_ACCEPTED);
		message.setSessionPresent(false);
		message.addUserProperty("trace", "ok");

		ConnAckEncoder encoder = new ConnAckEncoder();
		IoBuffer out = encoder.encode(session, message);
		byte[] encoded = new byte[out.remaining()];
		out.get(encoded);

        Assert.assertEquals((byte) (0x20), encoded[0]); // CONNACK
        Assert.assertTrue("expected properties in CONNACK", encoded.length > 5);
	}

	@Test
	public void subscribeDecoderSkipsV5Properties() throws Exception {
		IoBuffer buffer = buildSubscribeBufferV5("a/b");
		DummySession session = new DummySession();
		session.setAttribute(MQTTDecoder.PROTOCOL_VERSION, (int) MQTTProtocol.VERSION_5_0);
		CollectingDecoderOutput out = new CollectingDecoderOutput();

		SubscribeDecoder decoder = new SubscribeDecoder();
		buffer.mark();
		decoder.decode(session, buffer, out);

		SubscribeMessage msg = (SubscribeMessage) out.first();
		Assert.assertNotNull(msg);
		Assert.assertEquals(1, msg.subscriptions().size());
		Assert.assertEquals("a/b", msg.subscriptions().get(0).getTopicFilter());
	}

	private IoBuffer buildConnectBuffer(byte version, String clientId) throws Exception {
		byte[] protoName = "MQTT".getBytes("UTF-8");
		byte[] clientIdBytes = clientId.getBytes("UTF-8");
		int variableHeaderLength = 10;
		if (version == MQTTProtocol.VERSION_5_0) {
			variableHeaderLength = 11;
		}
		int payloadLength = 2 + clientIdBytes.length;
		int remainingLength = variableHeaderLength + payloadLength;

		IoBuffer buffer = IoBuffer.allocate(2 + remainingLength).setAutoExpand(true);
		buffer.put((byte) (0x10)); // CONNECT
		buffer.put(MQTTProtocol.encodeRemainingLength(remainingLength));
		buffer.putShort((short) protoName.length);
		buffer.put(protoName);
		buffer.put(version);
		buffer.put((byte) 0x02); // clean session
		buffer.putShort((short) 0);
		if (version == MQTTProtocol.VERSION_5_0) {
			buffer.put((byte) 0x00); // properties length
		}
		buffer.putShort((short) clientIdBytes.length);
		buffer.put(clientIdBytes);
		buffer.flip();
		return buffer;
	}

	private IoBuffer buildSubscribeBufferV5(String topic) throws Exception {
		byte[] topicBytes = topic.getBytes("UTF-8");
		int payloadLength = 2 + topicBytes.length + 1;
		int remainingLength = 2 + 1 + payloadLength; // packet id + properties length + payload
		IoBuffer buffer = IoBuffer.allocate(2 + remainingLength).setAutoExpand(true);
		buffer.put((byte) 0x82); // SUBSCRIBE with flags
		buffer.put(MQTTProtocol.encodeRemainingLength(remainingLength));
		buffer.putShort((short) 1);
		buffer.put((byte) 0x00); // properties length
		buffer.putShort((short) topicBytes.length);
		buffer.put(topicBytes);
		buffer.put((byte) 0x00); // qos 0
		buffer.flip();
		return buffer;
	}
}
