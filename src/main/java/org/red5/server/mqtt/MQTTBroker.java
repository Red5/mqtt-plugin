package org.red5.server.mqtt;

import java.io.File;
import java.util.Map;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.eclipse.moquette.spi.impl.AcceptAllAuthenticator;
import org.eclipse.moquette.spi.impl.FileAuthenticator;
import org.eclipse.moquette.spi.impl.SimpleMessaging;
import org.eclipse.moquette.spi.persistence.MapDBPersistentStore;
import org.red5.logging.Red5LoggerFactory;
import org.red5.server.mqtt.net.MQTTTransport;
import org.red5.server.mqtt.codec.MQTTProtocol;
import org.slf4j.Logger;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;

/**
 * MQTT broker.
 * 
 * Responsible for accepting client connections and message routing.
 * 
 * Message Components:
 <pre>
 * Topic
      - Hierarchical – usa/virginia/reston with wildcards # and +
      - Defined by the application

 * Payload
      - Byte array

 * Quality of Service
      - Fire and forget, At least once, Once and only once

 * Client Keep Alive
      - Maintains client session awareness
      - Enforced via client initiated ‘pings’

 * Last Will and Testament
      - Published on behalf of a client

 * Message Retention
      - Tells the broker to hang on to messages

 * Clean Start
      - Tells the broker to forget about the previous client connection

 * MQTT Persistence
      - Allows local persistence of data on the client side
      
 * Starting the broker and configuration options
      - Runs on Linux, Mac, Windows
      - Password setup (who has access)
      - ACL Setup (what clients can pub/sub on – plus support for pattern matching)
      - Basic scaling options (max clients, inflight messages, queued messages)
      - Timing parameters (retry for QOS resending)
      - Persistence options (how to store locally)
      - SQL options (how to authenticate)
 </pre>
 *
 * Initial source and research material courtesy of Moquette from Eclipse.
 *
 * @author Paul Gregoire (mondain@gmail.com)
 */
public class MQTTBroker implements ApplicationContextAware, InitializingBean, DisposableBean {

	private static Logger log = Red5LoggerFactory.getLogger(MQTTBroker.class);	

	private ApplicationContext applicationContext;
	
	private SimpleMessaging messaging;

	private String dbStorePath = System.getProperty("user.home") + File.separator + "mqtt_store.mapdb";
	
	private String passwdFileName;

	private IAuthenticator authenticator;

	private Set<Byte> supportedProtocolVersions;

	private int sessionExpiryIntervalDefault = -1;

	private int messageExpiryIntervalDefault = -1;

	private int topicAliasMaximum = 0;

	private int receiveMaximumDefault = -1;

	private int maximumPacketSize = MQTTProtocol.MAX_LENGTH_LIMIT;

	private int maximumQoS = 2;

	private boolean retainAvailable = true;

	private boolean wildcardSubscriptionAvailable = true;

	private boolean subscriptionIdentifierAvailable = true;

	private boolean sharedSubscriptionAvailable = false;

	private int serverKeepAlive = -1;
	
	
	@Override
    public void afterPropertiesSet() throws Exception {
		messaging = SimpleMessaging.getInstance();
		// setup storage
		MapDBPersistentStore mapStorage = new MapDBPersistentStore(dbStorePath);
		messaging.setMapStorage(mapStorage);
		// setup supported protocol versions
		if (supportedProtocolVersions == null || supportedProtocolVersions.isEmpty()) {
			supportedProtocolVersions = new HashSet<>(Arrays.asList(
					MQTTProtocol.VERSION_3_1,
					MQTTProtocol.VERSION_3_1_1,
					MQTTProtocol.VERSION_5_0));
		}
		messaging.setSupportedProtocolVersions(supportedProtocolVersions);
		messaging.setSessionExpiryIntervalDefault(sessionExpiryIntervalDefault);
		messaging.setMessageExpiryIntervalDefault(messageExpiryIntervalDefault);
		messaging.setTopicAliasMaximum(topicAliasMaximum);
		messaging.setReceiveMaximumDefault(receiveMaximumDefault);
		messaging.setMaximumQoS(maximumQoS);
		messaging.setRetainAvailable(retainAvailable);
		messaging.setWildcardSubscriptionAvailable(wildcardSubscriptionAvailable);
		messaging.setSubscriptionIdentifierAvailable(subscriptionIdentifierAvailable);
		messaging.setSharedSubscriptionAvailable(sharedSubscriptionAvailable);
		messaging.setServerKeepAlive(serverKeepAlive);
		// setup auth
		IAuthenticator authToUse = authenticator;
		if (authToUse == null) {
			if (passwdFileName == null || passwdFileName.isEmpty()) {
				authToUse = new AcceptAllAuthenticator();
				log.trace("Authentication accepting all");
			} else {
				authToUse = new FileAuthenticator(System.getProperty("user.home"), passwdFileName);
				log.trace("Authentication using File: {}", passwdFileName);
			}
		}
		messaging.setAuthenticator(authToUse);
		// initialize messaging
	    messaging.init();	    
	    // get mqtt handler and set the messaging instance
	    Map<String, MQTTTransport> transports = applicationContext.getBeansOfType(MQTTTransport.class);
	    for (MQTTTransport transport : transports.values()) {
	    	if (maximumPacketSize > 0) {
	    		transport.getHandler().setMaximumPacketSize(maximumPacketSize);
	    	}
	    	transport.getHandler().setMessaging(messaging);
	    }
    }

	@Override
    public void destroy() throws Exception {
		messaging.stop();
    }

	public String getDbStorePath() {
		return dbStorePath;
	}

	public void setDbStorePath(String dbStorePath) {
		this.dbStorePath = dbStorePath;
	}

	public String getPasswdFileName() {
		return passwdFileName;
	}

	public void setPasswdFileName(String passwdFileName) {
		this.passwdFileName = passwdFileName;
	}

	public void setAuthenticator(IAuthenticator authenticator) {
		this.authenticator = authenticator;
	}

	public void setSessionExpiryIntervalDefault(int sessionExpiryIntervalDefault) {
		this.sessionExpiryIntervalDefault = sessionExpiryIntervalDefault;
	}

	public void setMessageExpiryIntervalDefault(int messageExpiryIntervalDefault) {
		this.messageExpiryIntervalDefault = messageExpiryIntervalDefault;
	}

	public void setTopicAliasMaximum(int topicAliasMaximum) {
		this.topicAliasMaximum = topicAliasMaximum;
	}

	public void setReceiveMaximumDefault(int receiveMaximumDefault) {
		this.receiveMaximumDefault = receiveMaximumDefault;
	}

	public void setMaximumPacketSize(int maximumPacketSize) {
		this.maximumPacketSize = maximumPacketSize;
	}

	public void setMaximumQoS(int maximumQoS) {
		this.maximumQoS = maximumQoS;
	}

	public void setRetainAvailable(boolean retainAvailable) {
		this.retainAvailable = retainAvailable;
	}

	public void setWildcardSubscriptionAvailable(boolean wildcardSubscriptionAvailable) {
		this.wildcardSubscriptionAvailable = wildcardSubscriptionAvailable;
	}

	public void setSubscriptionIdentifierAvailable(boolean subscriptionIdentifierAvailable) {
		this.subscriptionIdentifierAvailable = subscriptionIdentifierAvailable;
	}

	public void setSharedSubscriptionAvailable(boolean sharedSubscriptionAvailable) {
		this.sharedSubscriptionAvailable = sharedSubscriptionAvailable;
	}

	public void setServerKeepAlive(int serverKeepAlive) {
		this.serverKeepAlive = serverKeepAlive;
	}

	public void setSupportedProtocolVersions(List<String> versions) {
		this.supportedProtocolVersions = parseProtocolVersions(versions);
	}

	private Set<Byte> parseProtocolVersions(List<String> versions) {
		if (versions == null || versions.isEmpty()) {
			return null;
		}
		Set<Byte> parsed = new HashSet<>();
		for (String version : versions) {
			String trimmed = version == null ? "" : version.trim();
			switch (trimmed) {
				case "3":
				case "3.1":
					parsed.add(MQTTProtocol.VERSION_3_1);
					break;
				case "3.1.1":
					parsed.add(MQTTProtocol.VERSION_3_1_1);
					break;
				case "5":
				case "5.0":
					parsed.add(MQTTProtocol.VERSION_5_0);
					break;
				default:
					throw new IllegalArgumentException("Unsupported protocol version: " + version);
			}
		}
		return parsed;
	}

	@Override
    public void setApplicationContext(ApplicationContext applicationContext) throws BeansException {
		this.applicationContext = applicationContext; 
    }

}
