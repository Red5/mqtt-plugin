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
package org.eclipse.moquette.proto.messages;

/**
 * The attributes Qos, Dup and Retain aren't used for Connect message
 * 
 * @author andrea
 */
public class ConnectMessage extends AbstractMessage {
    String m_protocolName;
    byte m_procotolVersion;
    
    //Connection flags
    boolean m_cleanSession;
    boolean m_willFlag;
    byte m_willQos;
    boolean m_willRetain;
    boolean m_passwordFlag;
    boolean m_userFlag;
    int m_keepAlive;
    
    //Variable part
    String m_username;
    String m_password;
    String m_clientID;
    String m_willtopic;
    String m_willMessage;

    //MQTT 5.0 properties (subset)
    int m_sessionExpiryInterval = -1;
    int m_willDelayInterval = -1;
    int m_receiveMaximum = -1;
    int m_maximumPacketSize = -1;
    String m_authMethod;
    byte[] m_authData;
    
    public ConnectMessage() {
        m_messageType = AbstractMessage.CONNECT;
    }

    public boolean isCleanSession() {
        return m_cleanSession;
    }

    public void setCleanSession(boolean cleanSession) {
        this.m_cleanSession = cleanSession;
    }

    public int getKeepAlive() {
        return m_keepAlive;
    }

    public void setKeepAlive(int keepAlive) {
        this.m_keepAlive = keepAlive;
    }

    public boolean isPasswordFlag() {
        return m_passwordFlag;
    }

    public void setPasswordFlag(boolean passwordFlag) {
        this.m_passwordFlag = passwordFlag;
    }

    public byte getProcotolVersion() {
        return m_procotolVersion;
    }

    public void setProcotolVersion(byte procotolVersion) {
        this.m_procotolVersion = procotolVersion;
    }

    public String getProtocolName() {
        return m_protocolName;
    }

    public void setProtocolName(String protocolName) {
        this.m_protocolName = protocolName;
    }

    public boolean isUserFlag() {
        return m_userFlag;
    }

    public void setUserFlag(boolean userFlag) {
        this.m_userFlag = userFlag;
    }

    public boolean isWillFlag() {
        return m_willFlag;
    }

    public void setWillFlag(boolean willFlag) {
        this.m_willFlag = willFlag;
    }

    public byte getWillQos() {
        return m_willQos;
    }

    public void setWillQos(byte willQos) {
        this.m_willQos = willQos;
    }

    public boolean isWillRetain() {
        return m_willRetain;
    }

    public void setWillRetain(boolean willRetain) {
        this.m_willRetain = willRetain;
    }

    public String getPassword() {
        return m_password;
    }

    public void setPassword(String password) {
        this.m_password = password;
    }

    public String getUsername() {
        return m_username;
    }

    public void setUsername(String username) {
        this.m_username = username;
    }

    public String getClientID() {
        return m_clientID;
    }

    public void setClientID(String clientID) {
        this.m_clientID = clientID;
    }

    public String getWillTopic() {
        return m_willtopic;
    }

    public void setWillTopic(String topic) {
        this.m_willtopic = topic;
    }

    public String getWillMessage() {
        return m_willMessage;
    }

    public void setWillMessage(String willMessage) {
        this.m_willMessage = willMessage;
    }

    public int getSessionExpiryInterval() {
        return m_sessionExpiryInterval;
    }

    public void setSessionExpiryInterval(int sessionExpiryInterval) {
        this.m_sessionExpiryInterval = sessionExpiryInterval;
    }

    public int getWillDelayInterval() {
        return m_willDelayInterval;
    }

    public void setWillDelayInterval(int willDelayInterval) {
        this.m_willDelayInterval = willDelayInterval;
    }

    public int getReceiveMaximum() {
        return m_receiveMaximum;
    }

    public void setReceiveMaximum(int receiveMaximum) {
        this.m_receiveMaximum = receiveMaximum;
    }

    public int getMaximumPacketSize() {
        return m_maximumPacketSize;
    }

    public void setMaximumPacketSize(int maximumPacketSize) {
        this.m_maximumPacketSize = maximumPacketSize;
    }

    public String getAuthMethod() {
        return m_authMethod;
    }

    public void setAuthMethod(String authMethod) {
        this.m_authMethod = authMethod;
    }

    public byte[] getAuthData() {
        return m_authData;
    }

    public void setAuthData(byte[] authData) {
        if (authData == null) {
            this.m_authData = null;
            return;
        }
        this.m_authData = new byte[authData.length];
        System.arraycopy(authData, 0, this.m_authData, 0, authData.length);
    }

    @Override
    public String toString() {
        String base = String.format("Connect [clientID: %s, prot: %s, ver: %02X, clean: %b]", m_clientID, m_protocolName, m_procotolVersion, m_cleanSession);
        if (m_willFlag) {
             base += String.format(" Will [QoS: %d, retain: %b]", m_willQos, m_willRetain);
        }
        return base;
    }
}
