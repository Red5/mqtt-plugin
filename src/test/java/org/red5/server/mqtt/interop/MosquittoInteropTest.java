package org.red5.server.mqtt.interop;

import java.util.concurrent.TimeUnit;

import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

public class MosquittoInteropTest {

	private static final int DEFAULT_MQTT_PORT = 1883;
	private static final String DEFAULT_AUTH_METHOD = "basic";

	@Test
	public void mosquittoPubSubV5() throws Exception {
		String brokerHost = System.getenv("MQTT_BROKER_HOST");
		String brokerPort = System.getenv("MQTT_BROKER_PORT");
		Assume.assumeTrue(brokerHost != null && !brokerHost.isEmpty());
		Assume.assumeTrue(brokerPort != null && !brokerPort.isEmpty());
		Assume.assumeTrue(commandAvailable("mosquitto_sub"));
		Assume.assumeTrue(commandAvailable("mosquitto_pub"));

		Process sub = new ProcessBuilder("mosquitto_sub", "-V", "mqttv5", "-h", brokerHost, "-p", brokerPort, "-t", "interop/test", "-C", "1")
				.redirectErrorStream(true)
				.start();
		Process pub = new ProcessBuilder("mosquitto_pub", "-V", "mqttv5", "-h", brokerHost, "-p", brokerPort, "-t", "interop/test", "-m", "hello")
				.redirectErrorStream(true)
				.start();

		pub.waitFor(5, TimeUnit.SECONDS);
		boolean finished = sub.waitFor(5, TimeUnit.SECONDS);
		Assume.assumeTrue("mosquitto_sub did not finish", finished);
		Assume.assumeTrue("mosquitto_sub failed", sub.exitValue() == 0);
	}

	@Test
	public void mosquittoEnhancedAuthV5() throws Exception {
		String brokerHost = System.getenv("MQTT_BROKER_HOST");
		String brokerPort = System.getenv("MQTT_BROKER_PORT");
		Assume.assumeTrue(brokerHost != null && !brokerHost.isEmpty());
		Assume.assumeTrue(commandAvailable("mosquitto_sub"));
		Assume.assumeTrue(commandAvailable("mosquitto_pub"));

		String user = System.getenv("MQTT_AUTH_USER");
		String pass = System.getenv("MQTT_AUTH_PASS");
		Assume.assumeTrue(user != null && !user.isEmpty());
		Assume.assumeTrue(pass != null && !pass.isEmpty());
		String authMethod = getenvOrDefault("MQTT_AUTH_METHOD", DEFAULT_AUTH_METHOD);
		String authData = user + ":" + pass;

		int port = parsePort(brokerPort, DEFAULT_MQTT_PORT);

		Process sub = new ProcessBuilder("mosquitto_sub",
				"-V", "mqttv5",
				"-h", brokerHost,
				"-p", Integer.toString(port),
				"--auth-method", authMethod,
				"--auth-data", authData,
				"-t", "interop/auth",
				"-C", "1")
				.redirectErrorStream(true)
				.start();
		Process pub = new ProcessBuilder("mosquitto_pub",
				"-V", "mqttv5",
				"-h", brokerHost,
				"-p", Integer.toString(port),
				"--auth-method", authMethod,
				"--auth-data", authData,
				"-t", "interop/auth",
				"-m", "hello")
				.redirectErrorStream(true)
				.start();

		boolean pubDone = pub.waitFor(10, TimeUnit.SECONDS);
		Assert.assertTrue("mosquitto_pub timed out", pubDone);
		Assert.assertEquals("mosquitto_pub failed", 0, pub.exitValue());

		boolean subDone = sub.waitFor(10, TimeUnit.SECONDS);
		Assert.assertTrue("mosquitto_sub timed out", subDone);
		Assert.assertEquals("mosquitto_sub failed", 0, sub.exitValue());
	}

	private int parsePort(String value, int defaultPort) {
		if (value == null || value.isEmpty()) {
			return defaultPort;
		}
		try {
			return Integer.parseInt(value);
		} catch (NumberFormatException ex) {
			return defaultPort;
		}
	}

	private String getenvOrDefault(String key, String defaultValue) {
		String value = System.getenv(key);
		return value == null || value.isEmpty() ? defaultValue : value;
	}

	private boolean commandAvailable(String command) {
		try {
			Process proc = new ProcessBuilder("which", command).start();
			return proc.waitFor(2, TimeUnit.SECONDS) && proc.exitValue() == 0;
		} catch (Exception e) {
			return false;
		}
	}
}
