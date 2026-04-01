package ch.fhnw.digi.mockups.case3.client;

import javax.annotation.PostConstruct;
import javax.jms.ConnectionFactory;

import ch.fhnw.digi.mockups.case3.JobAssignmentMessage;
import ch.fhnw.digi.mockups.case3.JobMessage;
import ch.fhnw.digi.mockups.case3.JobRequestMessage;
import org.apache.activemq.broker.scheduler.Job;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.jms.DefaultJmsListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.jms.annotation.JmsListener;
import org.springframework.jms.config.DefaultJmsListenerContainerFactory;
import org.springframework.jms.core.JmsTemplate;
import org.springframework.jms.support.converter.MappingJackson2MessageConverter;
import org.springframework.jms.support.converter.MessageConverter;
import org.springframework.jms.support.converter.MessageType;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Random;

@Component
public class MessageReceiver {

    private static Logger LOGGER = LogManager.getLogger();

	@Autowired
	private UI ui;

    @Autowired
    private JmsTemplate jmsTemplate;


	// FIXME: Nachrichten Empfangen und an das GUI weitergeben 
	// @see ui.addJobToList()
	// @see ui.assignJob()

    private int counter = 0;


//    @PostConstruct
//    void init() {
//        int counter = 0;
//
//        System.out.println("Sender ist bereit. Starte die Schleife für das Topic...");
//
//        while (true) {
//            JobMessage message = this.createRandomJob();
//
//            // Zwingend für Topics erforderlich
//            jmsTemplate.setPubSubDomain(true);
//            jmsTemplate.setMessageConverter(jacksonJmsMessageConverter());
//
//            final String correlationID = counter + "_message";
//
//            jmsTemplate.convertAndSend("jobPosting_test", message, m -> {
//                m.setStringProperty("someHeaderField", "someImportantValue");
//                m.setJMSCorrelationID(correlationID);
//                return m;
//            });
//
//            System.out.println("Job an Topic gesendet: " + message.getJobnumber());
//            counter++;
//
//            try {
//                Thread.sleep(2000);
//            } catch (InterruptedException e) {
//                Thread.currentThread().interrupt();
//                break; // Beendet die Schleife bei einem Unterbruch sicher
//            }
//        }
//    }

    @Scheduled(fixedRate = 2000) // Ausführung alle 2 Sekunden
    public void sendPeriodicJob() {
        JobMessage message = this.createRandomJob();

        jmsTemplate.setMessageConverter(jacksonJmsMessageConverter());
        jmsTemplate.setPubSubDomain(true);

        final String correlationID = counter + "_message";

        jmsTemplate.convertAndSend("newJobPostings", message, m -> {
            m.setStringProperty("someHeaderField", "someImportantValue");
            m.setStringProperty("region", message.getRegion());
            m.setStringProperty("jobType", message.getType().toString());
            m.setJMSCorrelationID(correlationID);
            return m;
        });

        LOGGER.info("Job posted to topic newJobPostings with region " + message.getRegion() + " and jobtype " + message.getType().toString() + " !");

        counter++;
    }

    @JmsListener(destination = "newJobPostings", containerFactory = "topicFactory", selector = "region IN ('Basel', 'Bern', 'Pratteln') AND jobType = 'Maintenance'")
    public void receiveMessage(JobMessage jobMessage) {

        LOGGER.info("Neuer Job für Region Basel empfangen: " + jobMessage.getJobnumber());
        ui.addJobToList(jobMessage);

        try {
            Thread.sleep(1000);
        } catch (InterruptedException e) {
        }

    }

    @JmsListener(destination = "jobRequestsByEmployees", containerFactory = "queueFactory")
    public void requestJob(JobRequestMessage jobRequestMessage) {

        LOGGER.info("Zuteilung empfangen für Job: " + jobRequestMessage.getJobnumber());

        JobAssignmentMessage jobAssignmentMessage = new JobAssignmentMessage();

        jobAssignmentMessage.setJobnumber(jobRequestMessage.getJobnumber());
        jobAssignmentMessage.setAssignedEmployee(jobRequestMessage.getRequestingEmployee());

        ui.assignJob(jobAssignmentMessage);
    }



    private JobMessage createRandomJob() {

        Random random = new Random();
        String[] regions = {"Zürich", "Bern", "Basel", "Genf", "Luzern", "Aarau", "Olten", "Solothurn", "Oensingen", "Liestal", "Pratteln"};
        String[] descriptions = {"Heizung defekt", "Netzwerkausfall", "Routinewartung", "Teileersatz"};
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("dd.MM.yyyy HH:mm");


        JobMessage message = new JobMessage();

        // Generate random numbers
        message.setJobnumber(String.valueOf(random.nextInt(90000) + 10000));
        message.setCustomernumber("CUST-" + (random.nextInt(900) + 100));

        // Select random text fields
        String randomRegion = regions[random.nextInt(regions.length)];
        message.setRegion(randomRegion);

        String randomDescription = descriptions[random.nextInt(descriptions.length)];
        message.setDescription(randomDescription);

        // Generate a random future date up to 14 days ahead
        LocalDateTime now = LocalDateTime.now();
        LocalDateTime scheduledTime = now.plusDays(random.nextInt(14)).plusHours(random.nextInt(24));
        message.setScheduledDateTime(scheduledTime.format(formatter));

        // Select a random JobType enum value
        JobMessage.JobType[] allTypes = JobMessage.JobType.values();
        JobMessage.JobType randomType = allTypes[random.nextInt(allTypes.length)];
        message.setType(randomType);

        return message;
    }



    @Bean
    public DefaultJmsListenerContainerFactory queueFactory(ConnectionFactory connectionFactory,
                                                           DefaultJmsListenerContainerFactoryConfigurer configurer) {
        DefaultJmsListenerContainerFactory factory = new DefaultJmsListenerContainerFactory();
        configurer.configure(factory, connectionFactory);

        // Zwingend false für das Lesen aus einer Queue
        factory.setPubSubDomain(false);
        factory.setMessageConverter(jacksonJmsMessageConverter());

        return factory;
    }
	
	
	@Bean
	public DefaultJmsListenerContainerFactory topicFactory(ConnectionFactory connectionFactory,
			DefaultJmsListenerContainerFactoryConfigurer configurer) {
		DefaultJmsListenerContainerFactory factory = new DefaultJmsListenerContainerFactory();

		configurer.configure(factory, connectionFactory);
		factory.setPubSubDomain(true);
		factory.setMessageConverter(jacksonJmsMessageConverter());

		return factory;
	}

	@Bean // Serialize message content to json/from using TextMessage
	public MessageConverter jacksonJmsMessageConverter() {
		MappingJackson2MessageConverter converter = new MappingJackson2MessageConverter();
		converter.setTargetType(MessageType.TEXT);
		converter.setTypeIdPropertyName("_type");
		return converter;
	}

}
