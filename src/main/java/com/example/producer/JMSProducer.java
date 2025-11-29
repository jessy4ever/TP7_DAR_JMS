package com.example.producer;

import javax.jms.Connection;
import javax.jms.DeliveryMode;
import javax.jms.MessageProducer;
import javax.jms.Session;
import javax.jms.TextMessage;
import javax.jms.Topic;
import javax.jms.ConnectionFactory;

import org.apache.activemq.ActiveMQConnectionFactory;

public class JMSProducer {
    public static void main(String[] args) {
        String brokerUrl = "tcp://localhost:61616"; // URL du broker
        Connection connection = null;
        Session session = null;

        try {
            // 1. Création de la ConnectionFactory
            ConnectionFactory factory = new ActiveMQConnectionFactory(brokerUrl);

            // 2. Création de la connection
            connection = factory.createConnection();
            connection.start();

            // 3. Création de la session (transactionnelle = true, ACK = AUTO_ACKNOWLEDGE)
            boolean transacted = true;
            session = connection.createSession(transacted, Session.AUTO_ACKNOWLEDGE);

            // 4. Création du Topic (destination)
            Topic topic = session.createTopic("MON_TOPIC_EXEMPLE");

            // 5. Création du producer
            MessageProducer producer = session.createProducer(topic);
            producer.setDeliveryMode(DeliveryMode.NON_PERSISTENT);

            // 6. Création et envoi du message
            String text = "Hello World! From: JMSProducer";
            TextMessage message = session.createTextMessage(text);

            producer.send(message);
            System.out.println("Message envoyé : " + text);

            // Comme la session est transactionnelle, valider la transaction
            session.commit();

        } catch (Exception e) {
            System.err.println("Erreur producer : " + e.getMessage());
            e.printStackTrace();
            try {
                if (session != null) session.rollback();
            } catch (Exception rollbackEx) {
                rollbackEx.printStackTrace();
            }
        } finally {
            // Fermeture
            try {
                if (session != null) session.close();
                if (connection != null) connection.close();
            } catch (Exception ignore) {}
        }
    }
}
