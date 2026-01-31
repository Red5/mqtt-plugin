/*
 * Copyright (c) 2012-2015 The original author or authors
 * ------------------------------------------------------
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Eclipse Public License v1.0
 * and Apache License v2.0 which accompanies this distribution.
 *
 * The Eclipse Public License is available at
 * http://www.eclipse.org/legal/epl-v10.html
 *
 * The Apache License v2.0 is available at
 * http://www.opensource.org/licenses/apache2.0.php
 *
 * You may elect to redistribute this code under either of these licenses.
 */
package org.red5.server.mqtt.codec;

import java.io.ByteArrayOutputStream;
import java.io.UnsupportedEncodingException;
import java.util.Arrays;

import org.apache.mina.core.buffer.IoBuffer;
import org.eclipse.moquette.proto.messages.AbstractMessage;
import org.red5.server.mqtt.codec.exception.CorruptedFrameException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Protocol data utilities.
 *
 * @author andrea
 * @author Paul Gregoire
 */
public class MQTTProtocol {

	private static final Logger log = LoggerFactory.getLogger(MQTTProtocol.class);
	
	public static final int MAX_LENGTH_LIMIT = 268435455;

	public static final byte VERSION_3_1 = 3;

	public static final byte VERSION_3_1_1 = 4;

	public static final byte VERSION_5_0 = 5;
	
	public static byte readMessageType(IoBuffer in) {
		byte h1 = in.get();
		byte messageType = (byte) ((h1 & 0x00F0) >> 4);
		return messageType;
	}

	public static boolean checkHeaderAvailability(IoBuffer in) {
		if (in.remaining() < 1) {
			return false;
		}
		in.skip(1); //skip the messageType byte
		int remainingLength = decodeRemainingLength(in);
		if (remainingLength == -1) {
			return false;
		}
		//check remaining length
		if (in.remaining() < remainingLength) {
			return false;
		}
		return true;
	}

	/**
	 * Decode the variable remaining length as defined in MQTT v3.1 specification (section 2.1).
	 *  
	 * @return the decoded length or -1 if needed more data to decode the length field.
	 */
	public static int decodeRemainingLength(IoBuffer in) {	
		int multiplier = 1;
		int value = 0;
		byte digit;
		do {
			if (in.remaining() < 1) {
				return -1;
			}
			digit = in.get();
			value += (digit & 0x7F) * multiplier;
			multiplier *= 128;
		} while ((digit & 0x80) != 0);
		log.trace("Decoded remaining length: {}", value);
		return value;
	}

	/**
	 * Decode a variable byte integer as defined by MQTT (used for properties length).
	 *
	 * @return the decoded value or -1 if needed more data to decode the field.
	 */
	public static int decodeVariableByteInteger(IoBuffer in) {
		return decodeRemainingLength(in);
	}

	public static long readUnsignedInt(IoBuffer in) {
		long b1 = in.get() & 0xFFL;
		long b2 = in.get() & 0xFFL;
		long b3 = in.get() & 0xFFL;
		long b4 = in.get() & 0xFFL;
		return (b1 << 24) | (b2 << 16) | (b3 << 8) | b4;
	}

	public static void skipUtf8String(IoBuffer in) throws CorruptedFrameException {
		if (in.remaining() < 2) {
			throw new CorruptedFrameException("Malformed UTF-8 string length");
		}
		int len = in.getUnsignedShort();
		if (in.remaining() < len) {
			throw new CorruptedFrameException("Malformed UTF-8 string content");
		}
		in.skip(len);
	}

	public static void skipBinaryData(IoBuffer in) throws CorruptedFrameException {
		if (in.remaining() < 2) {
			throw new CorruptedFrameException("Malformed binary data length");
		}
		int len = in.getUnsignedShort();
		if (in.remaining() < len) {
			throw new CorruptedFrameException("Malformed binary data content");
		}
		in.skip(len);
	}

	public static void skipProperty(IoBuffer in, int propertyId) throws CorruptedFrameException {
		switch (propertyId) {
			case 0x01: // payload format indicator
			case 0x17: // request problem info
			case 0x19: // request response info
			case 0x24: // maximum qos
			case 0x25: // retain available
			case 0x28: // wildcard subscription available
			case 0x29: // subscription identifier available
			case 0x2A: // shared subscription available
				if (in.remaining() < 1) {
					throw new CorruptedFrameException("Malformed property byte");
				}
				in.skip(1);
				return;
			case 0x02: // message expiry interval
			case 0x11: // session expiry interval
			case 0x18: // will delay interval
			case 0x27: // maximum packet size
				if (in.remaining() < 4) {
					throw new CorruptedFrameException("Malformed property int");
				}
				in.skip(4);
				return;
			case 0x21: // receive maximum
			case 0x22: // topic alias maximum
			case 0x23: // topic alias
			case 0x13: // server keep alive
				if (in.remaining() < 2) {
					throw new CorruptedFrameException("Malformed property short");
				}
				in.skip(2);
				return;
			case 0x03: // content type
			case 0x08: // response topic
			case 0x12: // assigned client identifier
			case 0x15: // authentication method
			case 0x1A: // response info
			case 0x1C: // server reference
			case 0x1F: // reason string
				skipUtf8String(in);
				return;
			case 0x09: // correlation data
			case 0x16: // authentication data
				skipBinaryData(in);
				return;
			case 0x0B: { // subscription identifier
				int len = decodeVariableByteInteger(in);
				if (len < 0) {
					throw new CorruptedFrameException("Malformed subscription identifier");
				}
				return;
			}
			case 0x26: // user property (key/value)
				skipUtf8String(in);
				skipUtf8String(in);
				return;
			default:
				throw new CorruptedFrameException("Unknown property id: " + propertyId);
		}
	}

	/**
	 * Encode the value in the format defined in specification as variable length array.
	 * 
	 * @throws IllegalArgumentException
	 *             if the value is not in the specification bounds [0..268435455].
	 */
	public static byte[] encodeRemainingLength(int value) throws CorruptedFrameException {
		if (value > MAX_LENGTH_LIMIT || value < 0) {
			throw new CorruptedFrameException("Value should in range 0.." + MAX_LENGTH_LIMIT + " found " + value);
		}
		ByteArrayOutputStream baos = new ByteArrayOutputStream();
		do {
			byte digit = (byte) (value % 128);
			value = value / 128;
			// if there are more digits to encode, set the top bit of this digit
			if (value > 0) {
				digit |= 0x80;
			}
			baos.write(digit);
		} while (value > 0);
		byte[] encoded = baos.toByteArray();
		log.trace("Encoded remaining length: {}", Arrays.toString(encoded));
		return encoded;
	}

	/**
	 * Load a string from the given buffer, reading first the two bytes of len and then the UTF-8 bytes of the string.
	 * 
	 * @return the decoded string or null if NEED_DATA
	 */
	public static String decodeString(IoBuffer in) throws UnsupportedEncodingException {
		if (in.remaining() < 2) {
			return null;
		}
		int strLen = in.getUnsignedShort();
		log.trace("String length: {}", strLen);
		if (in.remaining() < strLen) {
			return null;
		}
		byte[] strRaw = new byte[strLen];
		in.get(strRaw);
		return new String(strRaw, "UTF-8");
	}

	/**
	 * Return the bytes with string encoded as MSB, LSB and UTF-8 encoded string content.
	 */
	public static byte[] encodeString(String str) {
		byte[] out;
		try {
			byte[] raw = str.getBytes("UTF-8");
			out = new byte[raw.length + 2];
			out[0] = (byte) ((raw.length >>> 8) & 0xFF);
			out[1] = (byte) ((raw.length >>> 0) & 0xFF);
			System.arraycopy(raw, 0, out, 2, raw.length);
			log.trace("Encode string: {}", Arrays.toString(out));
		} catch (UnsupportedEncodingException ex) {
			log.error(null, ex);
			return null;
		}
		return out;
	}

	/**
	 * Return the number of bytes to encode the given remaining length value
	 */
	public static int numBytesToEncode(int len) {
		if (0 <= len && len <= 127)
			return 1;
		if (128 <= len && len <= 16383)
			return 2;
		if (16384 <= len && len <= 2097151)
			return 3;
		if (2097152 <= len && len <= 268435455)
			return 4;
		throw new IllegalArgumentException("value should be in the range [0..268435455]");
	}

	public static byte encodeFlags(AbstractMessage message) {
		byte flags = 0;
		if (message.isDupFlag()) {
			flags |= 0x08;
		}
		if (message.isRetainFlag()) {
			flags |= 0x01;
		}
		flags |= ((message.getQos().ordinal() & 0x03) << 1);
		return flags;
	}

}
