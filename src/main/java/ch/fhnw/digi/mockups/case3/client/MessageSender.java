package ch.fhnw.digi.mockups.case3.client;

import ch.fhnw.digi.mockups.case3.JobRequestMessage;
import org.apache.activemq.broker.scheduler.Job;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jms.core.JmsTemplate;
import org.springframework.jms.support.converter.MessageConverter;
import org.springframework.stereotype.Component;

import ch.fhnw.digi.mockups.case3.JobMessage;

@Component
public class MessageSender {

    private static Logger LOGGER = LogManager.getLogger();

	@Autowired
	private JmsTemplate jmsTemplate;
	@Autowired
	private MessageConverter jacksonJmsMessageConverter;

	void requestJobFromDispo(JobMessage job) {

        // FIXME: JobRequestMessage erzeugen und an Broker schicken

        LOGGER.info("Job requested: " + job.toString());
        JobRequestMessage requestMessage = new JobRequestMessage();

        requestMessage.setJobnumber(job.getJobnumber());
        requestMessage.setRequestingEmployee("Mitarbeiter_A");

        jmsTemplate.setPubSubDomain(false);
        jmsTemplate.setMessageConverter(jacksonJmsMessageConverter);

        jmsTemplate.convertAndSend("dispo.jobs.requestAssignment", requestMessage);
		


	}

}
