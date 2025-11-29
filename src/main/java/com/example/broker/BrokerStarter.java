package com.example.broker;

import org.apache.activemq.broker.BrokerService;

public class BrokerStarter {
    public static void main(String[] args) {
        BrokerService broker = new BrokerService();
        try {
            broker.setBrokerName("embedded-broker");
            broker.addConnector("tcp://0.0.0.0:61616");
            broker.setPersistent(false);

            broker.start();
            System.out.println("Broker ActiveMQ embarqué démarré sur tcp://0.0.0.0:61616");

            // ***** GARDER LE BROKER EN VIE *****
            broker.waitUntilStopped();

        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
