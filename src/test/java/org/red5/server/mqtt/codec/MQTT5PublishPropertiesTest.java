package org.red5.server.mqtt.codec;

import org.apache.mina.core.buffer.IoBuffer;
import org.apache.mina.core.session.DummySession;
import org.apache.mina.filter.codec.ProtocolDecoderOutput;
import org.eclipse.moquette.proto.messages.AbstractMessage;
import org.eclipse.moquette.proto.messages.PublishMessage;
import org.junit.Assert;
import org.junit.Test;
import org.red5.server.mqtt.codec.parser.PublishDecoder;

import java.util.ArrayList;
import java.util.List;

public class MQTT5PublishPropertiesTest {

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
	public void publishDecoderParsesExpiryAndAlias() throws Exception {
		DummySession session = new DummySession();
		session.setAttribute(MQTTDecoder.PROTOCOL_VERSION, (int) MQTTProtocol.VERSION_5_0);
		IoBuffer buffer = buildPublishV5("a/b", 1, 60, "payload", null, null, null, null, null);

		CollectingDecoderOutput out = new CollectingDecoderOutput();
		PublishDecoder decoder = new PublishDecoder();
		buffer.mark();
		decoder.decode(session, buffer, out);

		PublishMessage msg = (PublishMessage) out.first();
		Assert.assertNotNull(msg);
		Assert.assertEquals("a/b", msg.getTopicName());
		Assert.assertEquals(Integer.valueOf(1), msg.getTopicAlias());
		Assert.assertEquals(Integer.valueOf(60), msg.getMessageExpiryInterval());
	}

	@Test
	public void publishDecoderUsesTopicAliasMap() throws Exception {
		DummySession session = new DummySession();
		session.setAttribute(MQTTDecoder.PROTOCOL_VERSION, (int) MQTTProtocol.VERSION_5_0);
		PublishDecoder decoder = new PublishDecoder();

		CollectingDecoderOutput out1 = new CollectingDecoderOutput();
		IoBuffer first = buildPublishV5("alias/topic", 7, null, "payload", null, null, null, null, null);
		first.mark();
		decoder.decode(session, first, out1);

		CollectingDecoderOutput out2 = new CollectingDecoderOutput();
		IoBuffer second = buildPublishV5("", 7, null, "payload", null, null, null, null, null);
		second.mark();
		decoder.decode(session, second, out2);

		PublishMessage msg = (PublishMessage) out2.first();
		Assert.assertNotNull(msg);
		Assert.assertEquals("alias/topic", msg.getTopicName());
	}

	@Test
	public void publishDecoderParsesContentTypeAndResponseTopic() throws Exception {
		DummySession session = new DummySession();
		session.setAttribute(MQTTDecoder.PROTOCOL_VERSION, (int) MQTTProtocol.VERSION_5_0);
		byte[] correlationData = new byte[] { 0x01, 0x02 };
		IoBuffer buffer = buildPublishV5("a/b", null, null, "payload", (byte) 0x01,
				"application/json", "reply/one", correlationData, null);

		CollectingDecoderOutput out = new CollectingDecoderOutput();
		PublishDecoder decoder = new PublishDecoder();
		buffer.mark();
		decoder.decode(session, buffer, out);

		PublishMessage msg = (PublishMessage) out.first();
		Assert.assertNotNull(msg);
		Assert.assertEquals(Byte.valueOf((byte) 0x01), msg.getPayloadFormatIndicator());
		Assert.assertEquals("application/json", msg.getContentType());
		Assert.assertEquals("reply/one", msg.getResponseTopic());
		Assert.assertArrayEquals(correlationData, msg.getCorrelationData());
	}

	@Test
	public void publishDecoderParsesUserProperties() throws Exception {
		DummySession session = new DummySession();
		session.setAttribute(MQTTDecoder.PROTOCOL_VERSION, (int) MQTTProtocol.VERSION_5_0);
		List<AbstractMessage.UserProperty> userProps = new ArrayList<>();
		userProps.add(new AbstractMessage.UserProperty("source", "sensor-9"));
		IoBuffer buffer = buildPublishV5("a/b", null, null, "payload", null,
				null, null, null, userProps);

		CollectingDecoderOutput out = new CollectingDecoderOutput();
		PublishDecoder decoder = new PublishDecoder();
		buffer.mark();
		decoder.decode(session, buffer, out);

		PublishMessage msg = (PublishMessage) out.first();
		Assert.assertNotNull(msg);
		Assert.assertEquals(1, msg.getUserProperties().size());
		Assert.assertEquals("source", msg.getUserProperties().get(0).getKey());
		Assert.assertEquals("sensor-9", msg.getUserProperties().get(0).getValue());
	}

	private IoBuffer buildPublishV5(String topic, Integer alias, Integer expiry, String payload,
									Byte payloadFormatIndicator, String contentType, String responseTopic, byte[] correlationData,
									List<AbstractMessage.UserProperty> userProperties) throws Exception {
		byte[] topicBytes = topic.getBytes("UTF-8");
		byte[] payloadBytes = payload.getBytes("UTF-8");

		int propertiesLength = 0;
		if (expiry != null) {
			propertiesLength += 1 + 4;
		}
		if (alias != null) {
			propertiesLength += 1 + 2;
		}
		if (payloadFormatIndicator != null) {
			propertiesLength += 1 + 1;
		}
		if (contentType != null) {
			propertiesLength += 1 + 2 + contentType.getBytes("UTF-8").length;
		}
		if (responseTopic != null) {
			propertiesLength += 1 + 2 + responseTopic.getBytes("UTF-8").length;
		}
		if (correlationData != null) {
			propertiesLength += 1 + 2 + correlationData.length;
		}
		if (userProperties != null) {
			for (AbstractMessage.UserProperty prop : userProperties) {
				propertiesLength += 1 + 2 + prop.getKey().getBytes("UTF-8").length;
				propertiesLength += 2 + prop.getValue().getBytes("UTF-8").length;
			}
		}

		int variableHeaderLength = 2 + topicBytes.length + 1 + propertiesLength;
		int remainingLength = variableHeaderLength + payloadBytes.length;

		IoBuffer buffer = IoBuffer.allocate(2 + remainingLength).setAutoExpand(true);
		buffer.put((byte) 0x30); // PUBLISH QoS 0
		buffer.put(MQTTProtocol.encodeRemainingLength(remainingLength));
		buffer.putShort((short) topicBytes.length);
		if (topicBytes.length > 0) {
			buffer.put(topicBytes);
		}
		buffer.put((byte) propertiesLength);
		if (expiry != null) {
			buffer.put((byte) 0x02);
			buffer.putInt(expiry);
		}
		if (payloadFormatIndicator != null) {
			buffer.put((byte) 0x01);
			buffer.put(payloadFormatIndicator);
		}
		if (contentType != null) {
			buffer.put((byte) 0x03);
			byte[] contentBytes = contentType.getBytes("UTF-8");
			buffer.putShort((short) contentBytes.length);
			buffer.put(contentBytes);
		}
		if (responseTopic != null) {
			buffer.put((byte) 0x08);
			byte[] responseBytes = responseTopic.getBytes("UTF-8");
			buffer.putShort((short) responseBytes.length);
			buffer.put(responseBytes);
		}
		if (correlationData != null) {
			buffer.put((byte) 0x09);
			buffer.putShort((short) correlationData.length);
			buffer.put(correlationData);
		}
		if (userProperties != null) {
			for (AbstractMessage.UserProperty prop : userProperties) {
				buffer.put((byte) 0x26);
				byte[] keyBytes = prop.getKey().getBytes("UTF-8");
				buffer.putShort((short) keyBytes.length);
				buffer.put(keyBytes);
				byte[] valueBytes = prop.getValue().getBytes("UTF-8");
				buffer.putShort((short) valueBytes.length);
				buffer.put(valueBytes);
			}
		}
		if (alias != null) {
			buffer.put((byte) 0x23);
			buffer.putShort(alias.shortValue());
		}
		buffer.put(payloadBytes);
		buffer.flip();
		return buffer;
	}
}
