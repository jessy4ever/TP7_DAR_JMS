package com.example.consumer;

import javax.jms.Connection;
import javax.jms.ConnectionFactory;
import javax.jms.Message;
import javax.jms.MessageListener;
import javax.jms.Session;
import javax.jms.TextMessage;
import javax.jms.Topic;
import javax.jms.MessageConsumer;

import org.apache.activemq.ActiveMQConnectionFactory;

public class JMSConsumer {

    public static void main(String[] args) {
        String brokerUrl = "tcp://localhost:61616";
        Connection connection = null;
        Session session = null;

        try {
            // 1. Création de la connection factory
            ConnectionFactory factory = new ActiveMQConnectionFactory(brokerUrl);

            // 2. Création de la connection
            connection = factory.createConnection();
            connection.start();

            // 3. Session transactionnelle (true)
            session = connection.createSession(true, Session.AUTO_ACKNOWLEDGE);

            // 4. Topic
            Topic topic = session.createTopic("MON_TOPIC_EXEMPLE");

            // 5. Consumer
            MessageConsumer consumer = session.createConsumer(topic);

            // 6. Listener asynchrone
            Session finalSession = session; // rendre session accessible dans l’inner class

            consumer.setMessageListener(new MessageListener() {
                @Override
                public void onMessage(Message message) {
                    try {
                        if (message instanceof TextMessage) {
                            String text = ((TextMessage) message).getText();
                            System.out.println("Message reçu : " + text);
                        } else {
                            System.out.println("Message non texte reçu : " + message);
                        }
                        // commit de la session transactionnelle
                        finalSession.commit();

                    } catch (Exception e) {
                        e.printStackTrace();
                    }
                }
            });

            System.out.println("Consumer prêt. En attente de messages...");

            // Garder l’application vivante :
            synchronized (JMSConsumer.class) {
                JMSConsumer.class.wait();
            }

        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            try {
                if (session != null) session.close();
                if (connection != null) connection.close();
            } catch (Exception ignore) {}
        }
    }
}
