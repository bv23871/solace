import com.solacesystems.jcsmp.*;

public class QueuePublisher {

    private static final String HOST = "tcp://localhost:55554"; // Confirmed working port
    private static final String VPN_NAME = "default";
    private static final String USERNAME = "admin";
    private static final String PASSWORD = "solace123"; // Use your reset password
    private static final String QUEUE_NAME = "Q/Test/Orders";
    
    public static void main(String... args) throws JCSMPException {
        // 1. Configure Connection Properties
        final JCSMPProperties properties = new JCSMPProperties();
        properties.setProperty(JCSMPProperties.HOST, HOST);
        properties.setProperty(JCSMPProperties.VPN_NAME, VPN_NAME);
        properties.setProperty(JCSMPProperties.USERNAME, USERNAME);
        properties.setProperty(JCSMPProperties.PASSWORD, PASSWORD);
        
        JCSMPSession session = null;
        XMLMessageProducer producer = null;

        try {
            // 2. Establish Session
            session = JCSMPFactory.onlyInstance().createSession(properties);
            session.connect();
            System.out.println("Session connected. Creating producer...");
            
            // 3. Create Producer (for Guaranteed Messages)
            producer = session.getMessageProducer(new JCSMPStreamingPublishEventHandler() {
                @Override
                public void responseReceived(String messageId) {
                    // Confirms message was acknowledged by the broker
                    System.out.println("Message Acknowledged by Broker: " + messageId);
                }
                @Override
                public void handleError(String messageId, JCSMPException e, long timestamp) {
                    System.err.printf("Producer failed to deliver message: %s%n", e);
                }
            });

            // 4. Provision Queue (similar to EMS creating a destination)
            Queue queue = JCSMPFactory.onlyInstance().createQueue(QUEUE_NAME);
            
            // Note: Solace requires provisioning the endpoint if it doesn't exist
            session.provision(queue, new EndpointProperties(), JCSMPSession.FLAG_IGNORE_ALREADY_EXISTS);
            System.out.println("Queue provisioned: " + QUEUE_NAME);

            // 5. Create and Send Message
            TextMessage message = JCSMPFactory.onlyInstance().createMessage(TextMessage.class);
            message.setText("Order Message ID: " + System.currentTimeMillis());
            
            System.out.println("Publishing message...");
            producer.send(message, queue);

            System.out.println("Message published. Waiting for ACK...");
            Thread.sleep(1000); // Wait for ACK response
            
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            if (session != null) {
                session.closeSession();
                System.out.println("Session closed.");
            }
        }
    }
}
