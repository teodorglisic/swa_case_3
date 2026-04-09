package ch.fhnw.digi.mockups.case3.client;

import javax.annotation.PostConstruct;
import javax.jms.ConnectionFactory;
import javax.jms.JMSException;
import javax.jms.Topic;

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
import java.util.ArrayList;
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


    @JmsListener(destination = "dispo.jobs.new", containerFactory = "topicFactory", selector = "region = 'Solothurn'")
    public void receiveMessage(JobMessage jobMessage) {

        switch (jobMessage.getType()) {
            case Maintanence:
                LOGGER.info("Neuer Job für empfangen: " + jobMessage.getJobnumber());
                ui.addJobToList(jobMessage);
                break;
            case Repair:
                break;
        }



        try {
            Thread.sleep(1000);
        } catch (InterruptedException e) {
        }

    }


    @JmsListener(destination = "dispo.jobs.assignments", containerFactory = "topicFactory")
    public void receiveJobAssignment(JobAssignmentMessage jobAssignmentMessage) {
        LOGGER.info("Assignment für Job empfangen: " + jobAssignmentMessage.getJobnumber());
        ui.assignJob(jobAssignmentMessage);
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
