package org.red5.server.mqtt.codec;

import org.apache.mina.core.buffer.IoBuffer;
import org.apache.mina.core.session.DummySession;
import org.eclipse.moquette.proto.messages.PublishMessage;
import org.junit.Assert;
import org.junit.Test;
import org.red5.server.mqtt.codec.parser.PublishEncoder;

public class MQTT5PublishEncoderTest {

	@Test
	public void publishEncoderIncludesProperties() throws Exception {
		DummySession session = new DummySession();
		session.setAttribute(MQTTDecoder.PROTOCOL_VERSION, (int) MQTTProtocol.VERSION_5_0);

		PublishMessage message = new PublishMessage();
		message.setTopicName("a/b");
		message.setQos(org.eclipse.moquette.proto.messages.AbstractMessage.QOSType.MOST_ONE);
		message.setPayload("payload".getBytes("UTF-8"));
		message.setMessageExpiryInterval(30);
		message.setPayloadFormatIndicator((byte) 0x01);
		message.setContentType("application/json");
		message.setResponseTopic("reply/one");
		message.setCorrelationData(new byte[] { 0x01, 0x02 });
		message.addUserProperty("source", "sensor-9");

		PublishEncoder encoder = new PublishEncoder();
		IoBuffer out = encoder.encode(session, message);
		byte[] encoded = new byte[out.remaining()];
		out.get(encoded);

		Assert.assertEquals((byte) 0x30, encoded[0]); // PUBLISH
		Assert.assertTrue(containsByte(encoded, (byte) 0x02));
		Assert.assertTrue(containsByte(encoded, (byte) 0x01));
		Assert.assertTrue(containsByte(encoded, (byte) 0x03));
		Assert.assertTrue(containsByte(encoded, (byte) 0x08));
		Assert.assertTrue(containsByte(encoded, (byte) 0x09));
		Assert.assertTrue(containsByte(encoded, (byte) 0x26));
	}

	private boolean containsByte(byte[] data, byte value) {
		for (byte datum : data) {
			if (datum == value) {
				return true;
			}
		}
		return false;
	}
}
