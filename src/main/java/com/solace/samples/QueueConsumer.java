import com.solacesystems.jcsmp.*;

public class QueueConsumer {

    private static final String HOST = "tcp://localhost:55554";
    private static final String VPN_NAME = "default";
    private static final String USERNAME = "admin";
    private static final String PASSWORD = "solace123";
    private static final String QUEUE_NAME = "Q/Test/Orders";

    public static void main(String... args) throws JCSMPException {
        final JCSMPProperties properties = new JCSMPProperties();
        properties.setProperty(JCSMPProperties.HOST, HOST);
        properties.setProperty(JCSMPProperties.VPN_NAME, VPN_NAME);
        properties.setProperty(JCSMPProperties.USERNAME, USERNAME);
        properties.setProperty(JCSMPProperties.PASSWORD, PASSWORD);

        JCSMPSession session = null;

        try {
            session = JCSMPFactory.onlyInstance().createSession(properties);
            session.connect();
            System.out.println("Session connected. Binding consumer...");

            // 1. Define the Queue
            Queue queue = JCSMPFactory.onlyInstance().createQueue(QUEUE_NAME);

            // 2. Create the Flow (the client binding to the Queue)
            // Note: This is similar to a QueueReceiver in JMS/EMS
            ConsumerFlowProperties flowProps = new ConsumerFlowProperties();
            flowProps.setEndpoint(queue);
            flowProps.setAckMode(JCSMPConstants.FLAG_ACK_CLIENT); // Manual ACK, critical for guaranteed

            EndpointProperties endpointProps = new EndpointProperties();
            
            // Provision the Queue if it doesn't exist (optional, but good practice)
            session.provision(queue, endpointProps, JCSMPSession.FLAG_IGNORE_ALREADY_EXISTS);

            // 3. Create a listener for receiving messages
            XMLMessageListener messageListener = new XMLMessageListener() {
                @Override
                public void onReceive(BytesXMLMessage message) {
                    if (message instanceof TextMessage) {
                        System.out.printf("Received message: %s%n", ((TextMessage) message).getText());
                    }
                    // Acknowledge the message *after* processing is complete
                    message.ackMessage(); 
                    System.out.println("Message acknowledged.");
                }

                @Override
                public void onException(JCSMPException e) {
                    System.err.printf("Consumer received exception: %s%n", e);
                }
            };

            // 4. Start the flow
            FlowReceiver flowReceiver = session.createFlow(messageListener, flowProps, endpointProps);
            flowReceiver.start();

            // 5. Keep the main thread alive to receive messages
            System.out.println("Consumer started. Press Ctrl+C to exit...");
            while (!Thread.interrupted()) {
                Thread.sleep(1000);
            }

        } catch (InterruptedException e) {
            System.out.println("Consumer interrupted.");
        } finally {
            if (session != null) {
                session.closeSession();
            }
        }
    }
}
